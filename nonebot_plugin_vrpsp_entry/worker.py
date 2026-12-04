import asyncio
import time
from collections.abc import Callable

import httpx
from nonebot import get_bots, logger
from nonebot.adapters.onebot.v11 import Bot, Message, MessageSegment
from redis.exceptions import RedisError

from . import sending
from .client import Client
from .config import Config
from .models import POCKET_NAMES, Names, RedPocket, parse_id
from .store import Store

TASK_MAX_AGE_SECONDS = 3600


class Worker:
    def __init__(self, config: Config, bots: Callable = get_bots):
        self.config = config
        self.store = Store(config)
        self.names = Names()
        self.client: Client | None = None
        self.bots = bots
        self.active = asyncio.Event()
        self.tasks: list[asyncio.Task] = []
        self.pending_cursor = "0"
        self.last_bot_id: str | None = None
        self.group_list_lock = asyncio.Lock()

    def current_bot(self) -> tuple[str, Bot] | None:
        for identity, bot in self.bots().items():
            if isinstance(bot, Bot):
                self.last_bot_id = identity
                return identity, bot
        return None

    async def refresh_group_list(self, connection: tuple[str, Bot]) -> None:
        bot_id, bot = connection
        # 轮询与发送等待同一次刷新；Redis 按 QQ 记录查询窗口，重启后仍有效。
        async with self.group_list_lock:
            if self.current_bot() != connection or not await self.store.reserve_group_list(bot_id):
                return
            try:
                rows = await asyncio.wait_for(
                    bot.call_api("get_group_list", no_cache=True), timeout=10
                )
                if not isinstance(rows, list):
                    raise ValueError("invalid group list")
                groups = {str(parse_id(str(row["group_id"]))) for row in rows}
            except Exception as exc:
                logger.warning("无法获取当前 QQ 的群列表：{}", type(exc).__name__)
                return
            if self.current_bot() == connection:
                await self.store.save_group_list(bot_id, groups)

    async def start(self) -> None:
        if self.tasks:
            return
        self.client = Client(self.config)
        self.tasks = [
            asyncio.create_task(self.lease_loop(), name="vrpsp-entry-lease"),
            asyncio.create_task(self.poll_loop(), name="vrpsp-entry-poll"),
            asyncio.create_task(self.send_loop(), name="vrpsp-entry-send"),
        ]

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()
        self.active.clear()
        try:
            await self.store.release()
        except RedisError:
            pass
        await self.store.close()
        if self.client:
            await self.client.close()
            self.client = None

    async def lease_loop(self) -> None:
        while True:
            try:
                if await self.store.acquire():
                    await self.store.ensure()
                    self.active.set()
                else:
                    self.active.clear()
            except RedisError as exc:
                self.active.clear()
                logger.warning("入场 Redis 不可用：{}", type(exc).__name__)
            await asyncio.sleep(10)

    async def poll_once(self) -> None:
        if self.client is None:
            return
        self.current_bot()
        # 同号短暂离线时沿用最近账号；启动后尚未连接过账号时不猜测任务归属。
        if self.last_bot_id is None:
            return
        sources = sorted(self.config.vrpsp_entry_sources)
        results = await asyncio.gather(
            *(self.client.fetch(source) for source in sources), return_exceptions=True
        )
        subscriptions = await self.store.subscriptions()
        current = self.current_bot()
        bot_id = self.last_bot_id
        joined = None
        if current and subscriptions:
            await self.refresh_group_list(current)
            joined = await self.store.joined_groups(current[0])
        if self.current_bot() != current:
            return
        now_us = await self.store.time_us()
        rooms: dict[int, set[str]] = {}
        users: dict[int, set[str]] = {}
        pockets: dict[str, set[str]] = {}
        excluded: dict[int, set[str]] = {}
        for field in subscriptions:
            group, kind, identity = field.split(":")
            if joined is not None and group not in joined:
                continue
            if kind in {"room", "user"}:
                index = rooms if kind == "room" else users
                index.setdefault(int(identity), set()).add(group)
            elif kind == "excluded_room":
                excluded.setdefault(int(identity), set()).add(group)
            elif kind.removeprefix("pocket_") in POCKET_NAMES:
                pockets.setdefault(kind.removeprefix("pocket_"), set()).add(group)
        for source, result in zip(sources, results, strict=True):
            if isinstance(result, BaseException):
                # 不输出响应、URL 或连接凭据；VR 失败不妨碍 PSP。
                logger.warning("入场 {} 接口异常：{}", source.upper(), type(result).__name__)
                continue
            for entry in result:
                excluded_groups = excluded.get(entry.room_id, set())
                if isinstance(entry, RedPocket):
                    if not entry.time_us <= now_us < entry.time_us + 600_000_000:
                        continue
                    for group in sorted(pockets.get(entry.pocket_type, set()) - excluded_groups):
                        await self.store.enqueue_pocket(
                            group, entry, self.names.pocket_message(entry), bot_id
                        )
                    continue
                if not now_us - 600_000_000 <= entry.time_us <= now_us:
                    continue
                groups = rooms.get(entry.room_id, set()) | users.get(entry.uid, set())
                for group in sorted(groups - excluded_groups):
                    await self.store.enqueue(group, entry, self.names.message(entry), bot_id)

    @staticmethod
    def task_expired(message_id: str, task: dict, now_us: int) -> bool:
        queued_us = int(message_id.split("-", 1)[0]) * 1000
        return now_us - queued_us >= TASK_MAX_AGE_SECONDS * 1_000_000 or (
            "expires_us" in task and now_us >= int(task["expires_us"])
        )

    async def poll_loop(self) -> None:
        while True:
            await self.active.wait()
            started = time.monotonic()
            try:
                await self.poll_once()
            except (RedisError, ValueError, httpx.HTTPError) as exc:
                logger.warning("入场轮询异常：{}", type(exc).__name__)
            await asyncio.sleep(
                max(0, self.config.vrpsp_entry_poll_seconds - (time.monotonic() - started))
            )

    async def send_once(self) -> None:
        # 固定 consumer 恢复重启前 pending；分页遍历，失败消息不阻塞后面的新消息。
        pending = await self.store.read(self.pending_cursor)
        self.pending_cursor = pending[-1][0] if len(pending) == 100 else "0"
        fresh = await self.store.read(">")
        for message_id, task in pending + fresh:
            if not await self.store.renew():
                self.active.clear()
                return
            now_us = await self.store.time_us()
            now = now_us / 1_000_000
            # Stream ID 的毫秒时间就是入队时间，旧任务无需迁移即可检查有效期。
            if self.task_expired(message_id, task, now_us):
                await self.store.finish(message_id, task, "expired")
                continue
            if not await self.store.has_matching_subscription(task, self.names):
                await self.store.finish(message_id, task, "cancelled")
                continue
            current = self.current_bot()
            if current is not None and not any(
                match["bot_id"] == current[0] for match in task["matches"]
            ):
                await self.store.finish(message_id, task, "account_changed")
                continue
            due = await self.store.retry_due(message_id, now)
            member = None
            if current is not None:
                member = await self.store.is_joined_group(current[0], task["group"])
                if member is None and due:
                    await self.refresh_group_list(current)
                    member = await self.store.is_joined_group(current[0], task["group"])
                if member is False and self.current_bot() == current:
                    await self.store.finish(message_id, task, "not_in_group")
                    continue
            if not due:
                continue
            if current is None or member is None or self.current_bot() != current:
                await self.store.defer(message_id, now)
                continue
            checked_connection = current
            try:
                async with sending.limiter.slot():
                    # 查询群列表和等待限速期间，租约、订阅、任务有效期或连接都可能改变。
                    if not await self.store.renew():
                        self.active.clear()
                        return
                    if self.task_expired(message_id, task, await self.store.time_us()):
                        await self.store.finish(message_id, task, "expired")
                        continue
                    # 等待限速时缓存可能到期或更新；锁内只读缓存，绝不请求 OneBot 群列表。
                    member = await self.store.is_joined_group(checked_connection[0], task["group"])
                    if not await self.store.has_matching_subscription(task, self.names):
                        await self.store.finish(message_id, task, "cancelled")
                        continue
                    current = self.current_bot()
                    if current is None:
                        await self.store.defer(message_id, now)
                        continue
                    bot_id, bot = current
                    if not any(match["bot_id"] == bot_id for match in task["matches"]):
                        await self.store.finish(message_id, task, "account_changed")
                        continue
                    if current != checked_connection or member is None:
                        await self.store.defer(message_id, now)
                        continue
                    if not member:
                        await self.store.finish(message_id, task, "not_in_group")
                        continue
                    response = await asyncio.wait_for(
                        bot.send_group_msg(
                            group_id=int(task["group"]),
                            message=Message(MessageSegment.text(task["message"])),
                        ),
                        timeout=20,
                    )
                if (
                    not isinstance(response, dict)
                    or type(response.get("message_id")) is not int
                    or response["message_id"] == 0
                ):
                    raise ValueError("missing message_id")
            except Exception as exc:
                logger.warning("入场群消息发送失败：{}", type(exc).__name__)
                await self.store.defer(message_id, now)
                continue
            await self.store.finish(message_id, task, "sent")

    async def send_loop(self) -> None:
        while True:
            await self.active.wait()
            try:
                await self.send_once()
            except RedisError as exc:
                logger.warning("入场发送队列 Redis 异常：{}", type(exc).__name__)
            await asyncio.sleep(1)
