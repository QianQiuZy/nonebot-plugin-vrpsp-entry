import json
import uuid

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from .config import Config
from .models import POCKET_NAMES, Entry, Names, RedPocket

LEASE_SECONDS = 60
DEDUPE_SECONDS = 86400
GROUP_LIST_TTL_SECONDS = 3 * 60 * 60
CONSUMER_GROUP = "delivery"
CONSUMER = "sender"

RENEW = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('EXPIRE', KEYS[1], ARGV[2])
"""
RELEASE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
"""
RESERVE_GROUP_LIST = """
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], 'state', ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
"""
SAVE_GROUP_LIST = """
if redis.call('HGET', KEYS[1], 'state') ~= ARGV[1] then return 0 end
for i = 3, #ARGV do redis.call('HSET', KEYS[1], ARGV[i], '1') end
redis.call('HSET', KEYS[1], 'state', 'ready')
return redis.call('EXPIRE', KEYS[1], ARGV[2])
"""
SUBSCRIBE = """
if ARGV[3] and redis.call('HEXISTS', KEYS[1], ARGV[3]) == 1 then return -1 end
local sub = cjson.decode(ARGV[2])
local previous = redis.call('HGET', KEYS[1], ARGV[1])
if previous then
    local old = cjson.decode(previous)
    if not sub.min_price or old.min_price == sub.min_price then return 0 end
end
local clock = redis.call('TIME')
sub.since_us = string.format('%.0f', tonumber(clock[1]) * 1000000 + tonumber(clock[2]))
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(sub))
if previous then return 2 end
return 1
"""
RESTORE_ROOM = """
if redis.call('HDEL', KEYS[1], ARGV[1]) == 0 then return 0 end
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
local cutoff = now - tonumber(ARGV[3]) * 1000000
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', string.format('%.0f', cutoff))
redis.call('ZADD', KEYS[2], string.format('%.0f', now), ARGV[2])
redis.call('EXPIRE', KEYS[2], ARGV[3])
return 1
"""
ENQUEUE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call('EXISTS', KEYS[3]) == 1 then return 0 end
local task = cjson.decode(ARGV[5])
if redis.call('HEXISTS', KEYS[2], task.group .. ':excluded_room:' .. task.room_id) == 1 then
    return 0
end
local restored = redis.call('ZSCORE', KEYS[5], task.room_id)
if restored and tonumber(ARGV[4]) <= tonumber(restored) then return 0 end
task.event_us = ARGV[4]
if task.expires_us then
    local clock = redis.call('TIME')
    local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
    if now >= tonumber(task.expires_us) or tonumber(ARGV[4]) > now then
        return 0
    end
end
local matches = {}
for index = 2, 3 do
    local value = redis.call('HGET', KEYS[2], ARGV[index])
    if value then
        local sub = cjson.decode(value)
        if tonumber(sub.since_us) <= tonumber(ARGV[4]) and
           (not task.pocket_type or tonumber(sub.min_price) <= tonumber(task.amount)) then
            local bot_id = ARGV[7] ~= '' and ARGV[7] or sub.bot_id
            table.insert(matches, {field=ARGV[index], token=sub.token, bot_id=bot_id})
        end
    end
end
if #matches == 0 then return 0 end
task.matches = matches
redis.call('XADD', KEYS[4], '*', 'task', cjson.encode(task))
redis.call('SET', KEYS[3], 'queued', 'EX', ARGV[6])
return 1
"""
FINISH = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[3], 'EX', ARGV[4])
redis.call('XACK', KEYS[3], ARGV[5], ARGV[2])
redis.call('XDEL', KEYS[3], ARGV[2])
redis.call('HDEL', KEYS[4], ARGV[2])
return 1
"""


class RoomSubscriptionConflict(Exception):
    """本群对同一房间只能选择直接订阅或排除。"""


class Store:
    def __init__(self, config: Config):
        self.redis = Redis.from_url(
            config.vrpsp_entry_redis_url,
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=3,
        )
        self.prefix = config.vrpsp_entry_key_prefix
        self.owner = uuid.uuid4().hex
        self.subs = self.prefix + "subscriptions"
        self.outbox = self.prefix + "outbox"
        self.retry = self.prefix + "retry"
        self.lease = self.prefix + "lease"

    async def ensure(self) -> None:
        try:
            await self.redis.xgroup_create(self.outbox, CONSUMER_GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def acquire(self) -> bool:
        return bool(
            await self.redis.set(self.lease, self.owner, nx=True, ex=LEASE_SECONDS)
            or await self.renew()
        )

    async def renew(self) -> bool:
        return bool(await self.redis.eval(RENEW, 1, self.lease, self.owner, LEASE_SECONDS))

    async def release(self) -> None:
        await self.redis.eval(RELEASE, 1, self.lease, self.owner)

    async def time_us(self) -> int:
        seconds, microseconds = await self.redis.time()
        return seconds * 1_000_000 + microseconds

    def group_list_key(self, bot_id: str) -> str:
        return f"{self.prefix}group_list:{bot_id}"

    async def reserve_group_list(self, bot_id: str) -> bool:
        return bool(
            await self.redis.eval(
                RESERVE_GROUP_LIST,
                1,
                self.group_list_key(bot_id),
                self.owner,
                GROUP_LIST_TTL_SECONDS,
            )
        )

    async def save_group_list(self, bot_id: str, groups: set[str]) -> None:
        await self.redis.eval(
            SAVE_GROUP_LIST,
            1,
            self.group_list_key(bot_id),
            self.owner,
            GROUP_LIST_TTL_SECONDS,
            *groups,
        )

    async def joined_groups(self, bot_id: str) -> set[str] | None:
        fields = await self.redis.hgetall(self.group_list_key(bot_id))
        if fields.pop("state", None) != "ready":
            return None
        return set(fields)

    async def is_joined_group(self, bot_id: str, group: str) -> bool | None:
        state, member = await self.redis.hmget(self.group_list_key(bot_id), ["state", group])
        return member is not None if state == "ready" else None

    @staticmethod
    def field(group: str, kind: str, identity: int) -> str:
        return f"{group}:{kind}:{identity}"

    async def subscribe(self, group: str, kind: str, identity: int, bot_id: str) -> bool:
        sub = json.dumps({"bot_id": bot_id, "token": uuid.uuid4().hex})
        opposite = {"room": "excluded_room", "excluded_room": "room"}.get(kind)
        conflict_fields = [self.field(group, opposite, identity)] if opposite else []
        result = await self.redis.eval(
            SUBSCRIBE, 1, self.subs, self.field(group, kind, identity), sub, *conflict_fields
        )
        if result == -1:
            raise RoomSubscriptionConflict
        return bool(result)

    async def unsubscribe(self, group: str, kind: str, identity: int) -> bool:
        if kind == "excluded_room":
            return bool(
                await self.redis.eval(
                    RESTORE_ROOM,
                    2,
                    self.subs,
                    self.restored_rooms_key(group),
                    self.field(group, kind, identity),
                    str(identity),
                    DEDUPE_SECONDS,
                )
            )
        return bool(await self.redis.hdel(self.subs, self.field(group, kind, identity)))

    def restored_rooms_key(self, group: str) -> str:
        return f"{self.prefix}restored_rooms:{group}"

    async def subscribe_pocket(self, group: str, kind: str, minimum: int, bot_id: str) -> int:
        if kind not in POCKET_NAMES or type(minimum) is not int or not 0 <= minimum <= 2**53 - 1:
            raise ValueError("invalid pocket subscription")
        if kind == "guard":
            minimum = 0
        sub = json.dumps({"bot_id": bot_id, "token": uuid.uuid4().hex, "min_price": str(minimum)})
        return int(
            await self.redis.eval(
                SUBSCRIBE, 1, self.subs, self.field(group, "pocket_" + kind, 0), sub
            )
        )

    async def unsubscribe_pocket(self, group: str, kind: str) -> bool:
        if kind not in POCKET_NAMES:
            raise ValueError("invalid pocket type")
        return await self.unsubscribe(group, "pocket_" + kind, 0)

    async def subscriptions(self, group: str | None = None) -> dict[str, dict]:
        rows = await self.redis.hgetall(self.subs)
        return {
            field: json.loads(value)
            for field, value in rows.items()
            if group is None or field.startswith(group + ":")
        }

    async def enqueue(
        self, group: str, entry: Entry, message: str, bot_id: str | None = None
    ) -> bool:
        key = entry.delivery_key(group)
        task = json.dumps(
            {"group": group, "room_id": str(entry.room_id), "key": key, "message": message},
            ensure_ascii=False,
        )
        return bool(
            await self.redis.eval(
                ENQUEUE,
                5,
                self.lease,
                self.subs,
                self.prefix + "seen:" + key,
                self.outbox,
                self.restored_rooms_key(group),
                self.owner,
                self.field(group, "room", entry.room_id),
                self.field(group, "user", entry.uid),
                entry.time_us,
                task,
                DEDUPE_SECONDS,
                bot_id or "",
            )
        )

    async def read(self, cursor: str) -> list[tuple[str, dict]]:
        rows = await self.redis.xreadgroup(
            CONSUMER_GROUP, CONSUMER, {self.outbox: cursor}, count=100
        )
        return [
            (message_id, json.loads(fields["task"]))
            for _, items in rows
            for message_id, fields in items
        ]

    async def enqueue_pocket(
        self, group: str, pocket: RedPocket, message: str, bot_id: str | None = None
    ) -> bool:
        key = pocket.delivery_key(group)
        task = json.dumps(
            {
                "group": group,
                "room_id": str(pocket.room_id),
                "key": key,
                "message": message,
                "pocket_type": pocket.pocket_type,
                "amount": str(pocket.amount),
                "expires_us": str(pocket.time_us + 600_000_000),
            },
            ensure_ascii=False,
        )
        return bool(
            await self.redis.eval(
                ENQUEUE,
                5,
                self.lease,
                self.subs,
                self.prefix + "seen:" + key,
                self.outbox,
                self.restored_rooms_key(group),
                self.owner,
                self.field(group, "pocket_" + pocket.pocket_type, 0),
                "",
                pocket.time_us,
                task,
                DEDUPE_SECONDS,
                bot_id or "",
            )
        )

    async def has_matching_subscription(self, task: dict, names: Names | None = None) -> bool:
        matches = task["matches"]
        group = task["group"]
        fields = [match["field"] for match in matches]
        if "room_id" in task:
            exclusion = self.field(group, "excluded_room", int(task["room_id"]))
            async with self.redis.pipeline() as pipe:
                pipe.hmget(self.subs, [exclusion, *fields])
                pipe.zscore(self.restored_rooms_key(group), task["room_id"])
                (excluded, *rows), restored = await pipe.execute()
            if excluded is not None or (restored is not None and int(task["event_us"]) <= restored):
                return False
        else:
            # 升级前的队列没有独立房间号。只有本群存在排除规则才需要识别原房间。
            async with self.redis.pipeline() as pipe:
                pipe.hgetall(self.subs)
                pipe.zrange(self.restored_rooms_key(group), 0, -1)
                subs, restored_rooms = await pipe.execute()
            excluded_rooms = {
                int(field.rsplit(":", 1)[1])
                for field in subs
                if field.startswith(f"{group}:excluded_room:")
            }
            # 这些旧任务早于本版本的补回操作，不能在补回后重新发出。
            excluded_rooms.update(map(int, restored_rooms))
            if excluded_rooms and (
                names is None or names.legacy_room_excluded(task, excluded_rooms)
            ):
                return False
            rows = [subs.get(field) for field in fields]
        return any(
            row and json.loads(row)["token"] == match["token"]
            for match, row in zip(matches, rows, strict=True)
        )

    async def retry_due(self, message_id: str, now: float) -> bool:
        value = await self.redis.hget(self.retry, message_id)
        return not value or json.loads(value)["next"] <= now

    async def defer(self, message_id: str, now: float) -> None:
        value = await self.redis.hget(self.retry, message_id)
        attempts = json.loads(value)["attempts"] + 1 if value else 1
        delay = min(300, 2 ** min(attempts, 9))
        await self.redis.hset(
            self.retry, message_id, json.dumps({"attempts": attempts, "next": now + delay})
        )

    async def finish(self, message_id: str, task: dict, result: str) -> bool:
        return bool(
            await self.redis.eval(
                FINISH,
                4,
                self.lease,
                self.prefix + "seen:" + task["key"],
                self.outbox,
                self.retry,
                self.owner,
                message_id,
                result,
                DEDUPE_SECONDS,
                CONSUMER_GROUP,
            )
        )

    async def close(self) -> None:
        await self.redis.aclose()
