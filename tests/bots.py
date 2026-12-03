from unittest.mock import AsyncMock, MagicMock

from nonebot.adapters.onebot.v11 import Bot


def notification_bot(*groups: int | str):
    bot = MagicMock(spec=Bot)
    bot.call_api = AsyncMock(return_value=[{"group_id": group} for group in groups])
    bot.send_group_msg = AsyncMock(return_value={"message_id": 1})
    return bot
