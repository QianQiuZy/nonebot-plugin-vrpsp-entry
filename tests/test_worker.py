import asyncio
import gzip
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from nonebot_plugin_vrpsp_entry import sending
from nonebot_plugin_vrpsp_entry.client import Client
from nonebot_plugin_vrpsp_entry.config import Config
from nonebot_plugin_vrpsp_entry.models import SHANGHAI, Names, parse_entries
from nonebot_plugin_vrpsp_entry.worker import Worker

from .bots import notification_bot
from .test_store import new_entry, new_pocket


@pytest.fixture
async def worker(store):
    instance = Worker(Config())
    await instance.store.close()
    instance.store = store
    instance.active.set()
    instance.client = AsyncMock()
    bot = notification_bot(10)
    instance.bots = lambda: {"1": bot}
    yield instance


async def test_only_joined_subscribed_groups_receive_entries_and_pockets(worker, store):
    bot = notification_bot("10", 12)
    worker.bots = lambda: {"new": bot}
    for group in ("10", "11"):
        await store.subscribe(group, "room", 1820703922, "old")
        await store.subscribe(group, "user", 1203217682, "old")
        await store.subscribe_pocket(group, "battery", 100, "old")
    original = await store.subscriptions()
    entry, pocket = await new_entry(store), await new_pocket(store)
    worker.client.fetch.return_value = [entry, pocket]

    await worker.poll_once()
    bot.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
    tasks = [task for _, task in await store.read(">")]
    assert [(task["group"], task["key"]) for task in tasks] == [
        ("10", entry.delivery_key("10")),
        ("10", pocket.delivery_key("10")),
    ]
    key = store.group_list_key("new")
    assert 10_790 <= await store.redis.ttl(key) <= 10_800
    await store.redis.expire(key, 30)  # 模拟只余 30 秒，使用缓存不能延长有效期。
    bot.call_api.return_value = [{"group_id": 11}]
    await worker.poll_once()
    await worker.send_once()
    assert [call.kwargs["group_id"] for call in bot.send_group_msg.await_args_list] == [10, 10]
    bot.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
    assert 0 < await store.redis.ttl(key) <= 30
    assert await store.subscriptions() == original


async def test_leave_while_waiting_discards_pending_entry_and_unread_pocket(
    worker, store, monkeypatch
):
    bot = worker.bots()["1"]
    await store.subscribe("10", "room", 1820703922, "1")
    await store.subscribe_pocket("10", "battery", 0, "1")
    original = await store.subscriptions()
    entry, pocket = await new_entry(store), await new_pocket(store)
    await store.enqueue("10", entry, "pending")
    message_id, _ = (await store.read(">"))[0]
    await store.defer(message_id, 0)
    await store.enqueue_pocket("10", pocket, "unread", "1")

    @asynccontextmanager
    async def left_group():
        # 等待发送锁期间缓存到期，另一轮轮询刷新后确认已退群。
        await store.redis.expire(store.group_list_key("1"), 0)
        bot.call_api.return_value = []
        await worker.refresh_group_list(("1", bot))
        yield

    monkeypatch.setattr(sending.limiter, "slot", left_group)
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    assert bot.call_api.await_count == 2
    assert await store.redis.xlen(store.outbox) == 0
    assert not await store.redis.hgetall(store.retry)
    for event in (entry, pocket):
        assert (
            await store.redis.get(store.prefix + "seen:" + event.delivery_key("10"))
            == "not_in_group"
        )
    assert await store.subscriptions() == original


@pytest.mark.parametrize("bad_list", [RuntimeError("offline"), None, [{"group_id": 11}, {}]])
async def test_group_lookup_failure_preserves_events_until_membership_is_known(
    worker, store, bad_list, monkeypatch
):
    bot = worker.bots()["1"]
    bot.call_api.side_effect = [bad_list]
    await store.subscribe("10", "room", 1820703922, "1")
    await store.subscribe_pocket("11", "battery", 0, "1")
    worker.client.fetch.return_value = [await new_entry(store), await new_pocket(store)]
    await worker.poll_once()
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    retry = await store.redis.hkeys(store.retry)
    assert len(retry) == await store.redis.xlen(store.outbox) == 2

    for message_id in retry:
        await store.defer(message_id, 0)
    bot.call_api.side_effect = None
    await worker.send_once()
    await worker.poll_once()
    bot.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
    bot.send_group_msg.assert_not_awaited()
    assert 10_790 <= await store.redis.ttl(store.group_list_key("1")) <= 10_800
    assert len(await store.redis.hkeys(store.retry)) == 2

    # 模拟下一窗口，旧任务按原有效期清理，新事件使用恢复后的群列表。
    await store.redis.expire(store.group_list_key("1"), 0)
    later = await store.time_us() + 10_800_000_000
    with monkeypatch.context() as patch:
        patch.setattr(store, "time_us", AsyncMock(return_value=later))
        await worker.send_once()
    worker.client.fetch.return_value = [await new_entry(store), await new_pocket(store)]
    await worker.poll_once()
    await worker.send_once()
    assert bot.call_api.await_count == 2
    bot.send_group_msg.assert_awaited_once()
    assert bot.send_group_msg.await_args.kwargs["group_id"] == 10
    assert await store.redis.xlen(store.outbox) == 0
    assert not await store.redis.hgetall(store.retry)


async def test_reconnect_during_group_lookup_does_not_use_old_connection_list(worker, store):
    old, new = worker.bots()["1"], notification_bot()

    async def reconnect(*args, **kwargs):
        worker.bots = lambda: {"1": new}
        return [{"group_id": 10}]

    old.call_api.side_effect = reconnect
    await store.subscribe("10", "user", 1203217682, "1")
    await store.enqueue("10", await new_entry(store), "queued")
    await worker.send_once()
    message_id, _ = (await store.read("0"))[0]
    await store.defer(message_id, 0)
    await worker.send_once()
    old.send_group_msg.assert_not_awaited()
    new.send_group_msg.assert_not_awaited()
    new.call_api.assert_not_awaited()
    old.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
    assert await store.joined_groups("1") is None
    assert await store.redis.xlen(store.outbox) == 1


async def test_slow_group_refresh_is_shared_and_does_not_hold_command_send_lock(
    worker, store, monkeypatch
):
    bot = worker.bots()["1"]
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_lookup(*args, **kwargs):
        started.set()
        await release.wait()
        return [{"group_id": 10}]

    bot.call_api.side_effect = slow_lookup
    await store.subscribe("10", "user", 1203217682, "1")
    await store.enqueue("10", await new_entry(store), "entry", "1")
    worker.client.fetch.return_value = []
    sender = asyncio.create_task(worker.send_once())
    await asyncio.wait_for(started.wait(), 2)
    poll_refresh_started = asyncio.Event()
    refresh = worker.refresh_group_list

    async def poll_refresh(connection):
        poll_refresh_started.set()
        await refresh(connection)

    monkeypatch.setattr(worker, "refresh_group_list", poll_refresh)
    poller = asyncio.create_task(worker.poll_once())
    matcher = MagicMock(finish=AsyncMock())
    try:
        await asyncio.wait_for(poll_refresh_started.wait(), 2)
        await asyncio.wait_for(sending.finish(matcher, "reply"), 1)
        matcher.finish.assert_awaited_once_with("reply")
        bot.send_group_msg.assert_not_awaited()
    finally:
        release.set()
        await asyncio.gather(sender, poller)
    bot.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
    bot.send_group_msg.assert_awaited_once()


async def test_cached_groups_survive_restart_and_are_isolated_by_account(worker, store, redis_url):
    first = worker.bots()["1"]
    await worker.refresh_group_list(("1", first))
    await store.release()
    reconnected, other = notification_bot(11), notification_bot(12)
    bots = {"2": other}
    restarted = Worker(
        Config(vrpsp_entry_redis_url=redis_url, vrpsp_entry_key_prefix=store.prefix),
        bots=lambda: bots,
    )
    try:
        assert await restarted.store.acquire()
        await restarted.refresh_group_list(("2", other))
        assert await restarted.store.joined_groups("2") == {"12"}
        bots.clear()
        bots["1"] = reconnected
        await restarted.store.subscribe("10", "user", 1203217682, "1")
        await restarted.store.enqueue("10", await new_entry(restarted.store), "entry", "1")
        await restarted.send_once()
        reconnected.send_group_msg.assert_awaited_once()
        reconnected.call_api.assert_not_awaited()
        first.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
        other.call_api.assert_awaited_once_with("get_group_list", no_cache=True)
    finally:
        await restarted.store.release()
        await restarted.store.close()


async def test_source_failure_does_not_block_psp_and_old_future_rows_skipped(worker, store):
    await store.subscribe("10", "room", 1820703922, "1")
    await store.subscribe("10", "user", 1203217682, "1")
    valid = await new_entry(store)
    old = await new_entry(store, offset=-700_000_000)
    future = await new_entry(store, offset=100_000_000)

    async def fetch(source):
        if source == "vr":
            raise ValueError("not yet deployed")
        return [valid, old, future]

    worker.client.fetch.side_effect = fetch
    await worker.poll_once()
    await worker.poll_once()
    rows = await store.read(">")
    assert len(rows) == 1
    assert rows[0][1]["message"] == Names().message(valid)


async def test_cross_source_repeat_and_same_group_with_two_bots_sends_once(worker, store):
    await store.subscribe("10", "room", 1820703922, "1")
    await store.subscribe("10", "user", 1203217682, "2")
    entry = await new_entry(store)
    worker.client.fetch.return_value = [entry]
    first, second = notification_bot(10), notification_bot(10)
    worker.bots = lambda: {"1": first, "2": second}
    for _ in range(3):
        await worker.poll_once()
        await worker.send_once()
    first.send_group_msg.assert_awaited_once()
    second.send_group_msg.assert_not_awaited()
    args = first.send_group_msg.call_args.kwargs
    assert args["group_id"] == 10
    assert args["message"].extract_plain_text() == Names().message(entry)
    assert await store.redis.xlen(store.outbox) == 0


@pytest.mark.parametrize("result", [RuntimeError("offline"), {}, {"message_id": 0}])
async def test_send_failure_retains_pending_then_recovers(worker, store, result):
    await store.subscribe("10", "user", 1203217682, "1")
    entry = await new_entry(store)
    await store.enqueue("10", entry, "message")
    bot = notification_bot(10)
    bot.send_group_msg = AsyncMock()
    if isinstance(result, Exception):
        bot.send_group_msg.side_effect = result
    else:
        bot.send_group_msg.return_value = result
    worker.bots = lambda: {"1": bot}
    await worker.send_once()
    assert await store.redis.xlen(store.outbox) == 1
    retry = await store.redis.hgetall(store.retry)
    assert len(retry) == 1
    await worker.send_once()  # 未到重试时刻
    assert bot.send_group_msg.await_count == 1
    for key, value in retry.items():
        data = json.loads(value)
        data["next"] = 0
        await store.redis.hset(store.retry, key, json.dumps(data))
    bot.send_group_msg.side_effect = None
    bot.send_group_msg.return_value = {"message_id": 100}
    await worker.send_once()
    assert bot.send_group_msg.await_count == 2
    assert await store.redis.xlen(store.outbox) == 0


async def test_bot_disconnected_retains_task_and_cancel_discards(worker, store):
    await store.subscribe("10", "user", 1203217682, "1")
    await store.enqueue("10", await new_entry(store), "message")
    worker.bots = lambda: {}
    await worker.send_once()
    assert await store.redis.xlen(store.outbox) == 1
    await store.unsubscribe("10", "user", 1203217682)
    for key in await store.redis.hkeys(store.retry):
        await store.redis.hset(store.retry, key, '{"attempts":1,"next":0}')
    await worker.send_once()
    assert await store.redis.xlen(store.outbox) == 0


@pytest.mark.parametrize("pending", [False, True])
@pytest.mark.parametrize("tagged", [False, True])
async def test_replacement_bot_discards_backlog_but_uses_existing_subscriptions(
    worker, store, pending, tagged
):
    await store.subscribe("10", "room", 1820703922, "old_bot")
    await store.subscribe("10", "user", 1203217682, "old_bot")
    original = await store.subscriptions("10")
    assert not await store.subscribe("10", "room", 1820703922, "new_bot")
    entry = await new_entry(store)
    await store.enqueue("10", entry, "legacy message", "old_bot" if tagged else None)
    if pending:
        message_id, task = (await store.read(">"))[0]
        assert {match["bot_id"] for match in task["matches"]} == {"old_bot"}
        # 跨号清理不等待尚未到期的重试退避。
        await store.defer(message_id, (await store.time_us()) / 1_000_000)

    bot = notification_bot(10)
    worker.bots = lambda: {"new_bot": bot}
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0
    assert not await store.redis.hgetall(store.retry)
    assert await store.subscriptions("10") == original
    assert await store.redis.get(store.prefix + "seen:" + entry.delivery_key("10")) == (
        "account_changed"
    )

    # 被丢弃的事件即使仍在上游缓存中，也不能重新入队补发。
    worker.client.fetch.return_value = [entry]
    await worker.poll_once()
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()

    # 换号后继续轮询，旧订阅的新任务使用新号，且重复轮询只发送一次。
    worker.client.fetch.return_value = [await new_entry(store)]
    await worker.poll_once()
    await worker.poll_once()
    _, task = (await store.read(">"))[0]
    assert {match["bot_id"] for match in task["matches"]} == {"new_bot"}
    await worker.send_once()
    bot.send_group_msg.assert_awaited_once()
    assert bot.send_group_msg.call_args.kwargs["group_id"] == 10
    assert await store.redis.xlen(store.outbox) == 0
    assert await store.subscriptions("10") == original


async def test_resubscribe_while_waiting_for_send_slot_does_not_revive_old_task(
    worker, store, monkeypatch
):
    await store.subscribe("10", "user", 1203217682, "old_bot")
    await store.enqueue("10", await new_entry(store), "message", "new_bot")
    bot = notification_bot(10)
    worker.bots = lambda: {"new_bot": bot}

    @asynccontextmanager
    async def changed_subscription():
        await store.unsubscribe("10", "user", 1203217682)
        await store.subscribe("10", "user", 1203217682, "new_bot")
        yield

    monkeypatch.setattr(sending.limiter, "slot", changed_subscription)
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0


@pytest.mark.parametrize("reconnect_id", ["new_bot", "other_bot"])
async def test_offline_polling_remembers_task_account(worker, store, reconnect_id):
    await store.subscribe("10", "user", 1203217682, "old_bot")
    bot = notification_bot(10)
    worker.bots = lambda: {"new_bot": bot}
    worker.client.fetch.return_value = []
    await worker.poll_once()

    worker.bots = lambda: {}
    entry = await new_entry(store)
    worker.client.fetch.return_value = [entry]
    await worker.poll_once()
    await worker.send_once()
    message_id, task = (await store.read("0"))[0]
    assert {match["bot_id"] for match in task["matches"]} == {"new_bot"}
    await store.defer(message_id, 0)

    # 模拟 NoneBot 重启后同号恢复或换号，归属由持久化的任务决定。
    worker.last_bot_id = None
    worker.bots = lambda: {reconnect_id: bot}
    await worker.send_once()
    assert bot.send_group_msg.await_count == (1 if reconnect_id == "new_bot" else 0)
    assert await store.redis.xlen(store.outbox) == 0
    assert not await store.redis.hgetall(store.retry)


async def test_poll_waits_for_first_bot_connection(worker, store):
    await store.subscribe("10", "user", 1203217682, "old_bot")
    worker.bots = lambda: {}
    await worker.poll_once()
    worker.client.fetch.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0


async def test_account_switch_while_waiting_for_send_slot_discards_task(worker, store, monkeypatch):
    await store.subscribe("10", "user", 1203217682, "old_bot")
    await store.enqueue("10", await new_entry(store), "message", "old_bot")
    old_bot, new_bot = notification_bot(10), notification_bot(10)
    worker.bots = lambda: {"old_bot": old_bot}

    @asynccontextmanager
    async def switched_account():
        worker.bots = lambda: {"new_bot": new_bot}
        yield

    monkeypatch.setattr(sending.limiter, "slot", switched_account)
    await worker.send_once()
    old_bot.send_group_msg.assert_not_awaited()
    new_bot.send_group_msg.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0


@pytest.mark.parametrize("pending", [False, True])
@pytest.mark.parametrize("age_seconds", [3599, 3600, 3601])
async def test_task_expires_one_hour_after_enqueue(
    worker, store, monkeypatch, pending, age_seconds
):
    await store.subscribe("10", "user", 1203217682, "1")
    entry = await new_entry(store)
    await store.enqueue("10", entry, "message")
    message_id, _ = (await store.redis.xrange(store.outbox))[0]
    queued_us = int(message_id.split("-", 1)[0]) * 1000
    now_us = queued_us + age_seconds * 1_000_000
    if pending:
        await store.read(">")
        # 过期任务必须跳过未来的重试时间；未过期任务正常发送。
        await store.defer(message_id, now_us / 1_000_000 if age_seconds >= 3600 else 0)
    monkeypatch.setattr(store, "time_us", AsyncMock(return_value=now_us))
    bot = worker.bots()["1"]
    await worker.send_once()
    assert bot.send_group_msg.await_count == (1 if age_seconds < 3600 else 0)
    assert await store.redis.xlen(store.outbox) == 0
    assert (await store.redis.xpending(store.outbox, "delivery"))["pending"] == 0
    assert not await store.redis.hgetall(store.retry)
    assert await store.redis.get(store.prefix + "seen:" + entry.delivery_key("10")) == (
        "sent" if age_seconds < 3600 else "expired"
    )
    assert not await store.enqueue("10", entry, "must not replay")


async def test_expired_task_is_cleaned_even_without_online_bot(worker, store, monkeypatch):
    await store.subscribe("10", "user", 1203217682, "1")
    await store.enqueue("10", await new_entry(store), "message")
    message_id, _ = (await store.read(">"))[0]
    now_us = int(message_id.split("-", 1)[0]) * 1000 + 3_600_000_000
    await store.defer(message_id, now_us / 1_000_000)
    worker.bots = lambda: {}
    monkeypatch.setattr(store, "time_us", AsyncMock(return_value=now_us))
    await worker.send_once()
    assert await store.redis.xlen(store.outbox) == 0
    assert not await store.redis.hgetall(store.retry)


async def test_task_expiring_while_waiting_for_send_slot_is_not_sent(worker, store, monkeypatch):
    await store.subscribe("10", "user", 1203217682, "1")
    await store.enqueue("10", await new_entry(store), "message")
    message_id, _ = (await store.redis.xrange(store.outbox))[0]
    queued_us = int(message_id.split("-", 1)[0]) * 1000
    clock = AsyncMock(return_value=queued_us + 3_599_000_000)
    monkeypatch.setattr(store, "time_us", clock)
    bot = worker.bots()["1"]

    @asynccontextmanager
    async def expired_while_waiting():
        clock.return_value = queued_us + 3_600_000_000
        yield

    monkeypatch.setattr(sending.limiter, "slot", expired_while_waiting)
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0


async def test_large_pending_backlog_does_not_starve_fresh_messages(worker, store):
    await store.subscribe("10", "user", 1203217682, "1")
    for offset in range(110):
        await store.enqueue("10", await new_entry(store, offset=offset), f"{offset}")
    worker.bots = lambda: {}
    await worker.send_once()
    await worker.send_once()
    assert await store.redis.hlen(store.retry) == 110
    bot = notification_bot(10)
    worker.bots = lambda: {"1": bot}
    await store.enqueue("10", await new_entry(store, offset=1_000_000), "fresh")
    await worker.send_once()
    assert bot.send_group_msg.await_count == 1
    assert bot.send_group_msg.call_args.kwargs["message"].extract_plain_text() == "fresh"


async def test_http_contract_gzip_and_empty_response():
    config = Config(vrpsp_entry_sources={"psp"})
    client = Client(config)

    def respond(request):
        assert str(request.url) == "https://psp.qianqiuzy.cn/gift/entry?cache=1"
        body = json.dumps({"mode": "cache", "cache": 1, "items": []}).encode()
        return httpx.Response(
            200,
            content=gzip.compress(body),
            headers={"Content-Encoding": "gzip", "Content-Type": "application/json"},
        )

    await client.http.aclose()
    client.http = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    try:
        assert await client.fetch("psp") == []
    finally:
        await client.close()


def test_text_segments_cannot_inject_cq_codes():
    from nonebot.adapters.onebot.v11 import Message, MessageSegment

    entry = parse_entries(
        {
            "mode": "cache",
            "cache": 1,
            "items": [{"room_id": 1, "uid": 2, "event_time": "2026-10-08T22:30:00+08:00"}],
        }
    )[0]
    names = Names()
    names.users[2] = "[CQ:at,qq=all]"
    message = Message(MessageSegment.text(names.message(entry)))
    assert len(message) == 1
    assert message[0].type == "text"


async def test_pockets_cross_source_threshold_scope_and_exact_notifications(worker, store):
    await store.subscribe_pocket("10", "guard", 0, "1")
    await store.subscribe_pocket("10", "battery", 100, "1")
    await store.subscribe_pocket("10", "gift", 520, "1")
    await store.subscribe(
        "11", "room", 1820703922, "1"
    )  # Entry subscriptions do not imply pockets.
    guard = await new_pocket(store, kind="guard", amount=5)
    battery = await new_pocket(store, amount=100)
    gift = await new_pocket(store, kind="gift", amount=520)
    low = await new_pocket(store, amount=99)
    low_gift = await new_pocket(store, kind="gift", amount=519)
    future = await new_pocket(store, offset=100_000_000)
    old = await new_pocket(store, offset=-600_000_000)
    worker.client.fetch.return_value = [guard, battery, gift, low, low_gift, future, old]
    await worker.poll_once()
    await worker.poll_once()
    await worker.send_once()
    bot = worker.bots()["1"]
    assert bot.send_group_msg.await_count == 3
    calls = [call.kwargs for call in bot.send_group_msg.call_args_list]
    assert all(call["group_id"] == 10 for call in calls)
    assert [call["message"].extract_plain_text() for call in calls] == [
        "花礼Harei有红包啦！\n舰长红包5个\n开始时间："
        + guard.when.astimezone(SHANGHAI).strftime("%H:%M:%S"),
        "花礼Harei有红包啦！\n电池红包100电池\n开始时间："
        + battery.when.astimezone(SHANGHAI).strftime("%H:%M:%S"),
        "花礼Harei有红包啦！\n礼物红包520电池\n开始时间："
        + gift.when.astimezone(SHANGHAI).strftime("%H:%M:%S"),
    ]
    assert await store.redis.xlen(store.outbox) == 0


@pytest.mark.parametrize("kind,amount", [("guard", 50), ("battery", 100), ("gift", 520)])
async def test_pocket_cancellation_discards_pending_message(worker, store, kind, amount):
    await store.subscribe_pocket("10", kind, 0, "1")
    pocket = await new_pocket(store, kind=kind, amount=amount)
    assert await store.enqueue_pocket("10", pocket, "queued", "1")
    assert await store.unsubscribe_pocket("10", kind)
    await worker.send_once()
    worker.bots()["1"].send_group_msg.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0


async def test_expired_red_pocket_is_discarded_even_offline_before_retry_due(
    worker, store, monkeypatch
):
    await store.subscribe_pocket("10", "battery", 0, "1")
    pocket = await new_pocket(store)
    assert await store.enqueue_pocket("10", pocket, "expired", "1")
    message_id, _ = (await store.read(">"))[0]
    now_us = pocket.time_us + 600_000_000
    await store.defer(message_id, now_us / 1_000_000)
    monkeypatch.setattr(store, "time_us", AsyncMock(return_value=now_us))
    worker.bots = lambda: {}
    await worker.send_once()
    assert await store.redis.xlen(store.outbox) == 0
    assert not await store.redis.hgetall(store.retry)
    assert await store.redis.get(store.prefix + "seen:" + pocket.delivery_key("10")) == "expired"


@pytest.mark.parametrize("change", ["expiry", "cancel", "threshold", "account"])
async def test_pocket_waiting_send_slot_rechecks_validity(worker, store, monkeypatch, change):
    await store.subscribe_pocket("10", "battery", 100, "1")
    pocket = await new_pocket(store)
    assert await store.enqueue_pocket("10", pocket, "queued", "1")
    bot = worker.bots()["1"]

    @asynccontextmanager
    async def changed():
        if change == "expiry":
            monkeypatch.setattr(
                store, "time_us", AsyncMock(return_value=pocket.time_us + 600_000_000)
            )
        elif change == "cancel":
            await store.unsubscribe_pocket("10", "battery")
        elif change == "threshold":
            await store.subscribe_pocket("10", "battery", 200, "1")
        else:
            worker.bots = lambda: {"2": bot}
        yield

    monkeypatch.setattr(sending.limiter, "slot", changed)
    await worker.send_once()
    bot.send_group_msg.assert_not_awaited()
    await worker.send_once()
    assert await store.redis.xlen(store.outbox) == 0


async def test_room_exclusion_and_restore_filter_only_this_group_and_room(worker, store):
    room, other_room = 27628019, 1820703922
    bot = notification_bot(10, 11)
    worker.bots = lambda: {"1": bot}
    kinds = ("guard", "battery", "gift")
    for group in ("10", "11"):
        await store.subscribe(group, "user", 1203217682, "1")
        for kind in kinds:
            await store.subscribe_pocket(group, kind, 0, "1")
    assert await store.subscribe("10", "excluded_room", room, "1")
    events = [await new_entry(store, room=room)]
    events += [await new_pocket(store, kind=kind, room=room) for kind in kinds]
    other = [await new_entry(store, room=other_room), await new_pocket(store, room=other_room)]
    worker.client.fetch.return_value = events + other
    await worker.poll_once()
    pending = await store.read(">")
    assert len(pending) == 8
    assert all(t["room_id"] != str(room) or t["group"] == "11" for _, t in pending)

    assert await store.unsubscribe("10", "excluded_room", room)
    # 上游重复返回原先被排除的事件，同时返回补回后的四条新事件。
    fresh = [await new_entry(store, room=room)]
    fresh += [await new_pocket(store, kind=kind, room=room) for kind in kinds]
    worker.client.fetch.return_value = events + other + fresh
    await worker.poll_once()
    await worker.send_once()
    groups = [call.kwargs["group_id"] for call in bot.send_group_msg.await_args_list]
    assert groups.count(10) == 6 and groups.count(11) == 10
    for event in events:
        assert await store.redis.get(store.prefix + "seen:" + event.delivery_key("10")) is None
    assert await store.redis.xlen(store.outbox) == 0


@pytest.mark.parametrize("restore", [False, True])
async def test_queued_notifications_obey_exclusion_changed_in_send_slot(
    worker, store, monkeypatch, restore
):
    room = 27628019
    await store.subscribe("10", "user", 1203217682, "1")
    await store.subscribe_pocket("10", "battery", 0, "1")
    entry, pocket = await new_entry(store, room=room), await new_pocket(store, room=room)
    assert await store.enqueue("10", entry, "entry")
    assert await store.enqueue_pocket("10", pocket, "pocket", "1")

    @asynccontextmanager
    async def change():
        assert await store.subscribe("10", "excluded_room", room, "1")
        if restore:
            assert await store.unsubscribe("10", "excluded_room", room)
        yield

    monkeypatch.setattr(sending.limiter, "slot", change)
    await worker.send_once()
    worker.bots()["1"].send_group_msg.assert_not_awaited()
    assert await store.redis.xlen(store.outbox) == 0


async def test_client_parses_new_field_without_losing_entries():
    body = {
        "mode": "cache",
        "cache": 1,
        "items": [
            {"room_id": 1820703922, "uid": 1203217682, "event_time": "2026-11-16T01:02:03+08:00"}
        ],
        "red_pocket": [
            {
                "room_id": 1820703922,
                "pocket_type": "battery",
                "battery_num": 100,
                "event_time": "2026-11-16T01:02:03+08:00",
            }
        ],
    }
    client = Client(Config())
    await client.http.aclose()
    client.http = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, json=body))
    )
    try:
        events = await client.fetch("vup")
        assert len(events) == 2
        assert Names().message(events[0]) == "泽音Melody在01:02:03进入了花礼Harei的直播间"
        assert (
            Names().pocket_message(events[1])
            == "花礼Harei有红包啦！\n电池红包100电池\n开始时间：01:02:03"
        )
    finally:
        await client.close()
