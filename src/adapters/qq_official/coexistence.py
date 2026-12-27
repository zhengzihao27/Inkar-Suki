"""对已匹配群号的纯文字消息和群文件执行 OneBot 优先仲裁。"""

import asyncio
import json

from nonebot.adapters.onebot.v11 import Bot, GroupMessageEvent, GroupUploadNoticeEvent
from nonebot.exception import IgnoredException
from nonebot.log import logger
from nonebot.message import event_preprocessor

from src.utils.group_message_claims import GroupMessageClaims
from src.utils.identity import IdentityStore
from src.utils.qq_official_config import QQCoexistenceConfig
from src.utils.waves import RELAY_CONFIG, gscore_command


def message_text(bot: Bot, event: GroupMessageEvent) -> str | None:
    text = []
    for segment in event.message:
        if segment.type == "text":
            text.append(segment.data["text"])
        elif segment.type == "reply" or (segment.type == "at" and str(segment.data.get("qq")) == bot.self_id):
            continue
        else:
            # 图片、附件及提及其他成员不按纯文本合并，避免丢失业务参数。
            return None
    content = "".join(text).strip()
    if "/" in bot.config.command_start and content.startswith("/"):
        content = content[1:].lstrip()
    if not content:
        return None
    # GsCore 群消息由 waves 在专线写入前仲裁，避免原生规则提前认领。
    if gscore_command(content) and RELAY_CONFIG.is_file():
        return None
    # 只发「音卡」并带引用时没有独立正文，也由 waves 在实际投递前统一判重。
    if content.removeprefix("/").lstrip() == "音卡" and (
        getattr(event, "reply", None)
        or (getattr(event, "qq_official", False) and getattr(bot.source, "message_type", None) == 103)
    ):
        if gscore_command("音卡 请解释引用的消息") and RELAY_CONFIG.is_file():
            return None
    # 官方身份查询不能被没有该接口的 OneBot 提前认领，保留配置的命令前缀。
    for prefix in bot.config.command_start | {""}:
        if content.startswith(prefix):
            command = content[len(prefix):].split(maxsplit = 1)
            # 授权命令只由 OneBot 处理，相同文本可能来自不同申请人。
            if command and command[0] in {"官号信息", "qq身份", "设置群绑定", "提交群绑定",
                                          "通过群匹配", "拒绝群匹配", "群绑定列表", "批量绑定", "确认全部通过"}:
                return None
    return content


def install_coexistence(identities: IdentityStore, config: QQCoexistenceConfig) -> None:
    from . import QQCompatBot

    claims = GroupMessageClaims(identities, config)

    @event_preprocessor
    async def prefer_onebot_file(bot: Bot, event: GroupUploadNoticeEvent) -> None:
        if not config.enabled or event.group_id <= 0 or not event.file.name or event.file.size < 0:
            return
        official = isinstance(bot, QQCompatBot)
        if not official and not await asyncio.to_thread(claims.has_official_group, event.group_id):
            return
        # 两种协议的文件 ID、下载地址及用户 ID 不同，使用共有的原始文件名和大小。
        fingerprint = json.dumps([event.file.name, event.file.size], ensure_ascii = True, separators = (",", ":"))
        accepted = await claims.accept(event.group_id, fingerprint, official = official, kind = "file")
        logger.debug("群文件共存仲裁：group_id={} protocol={} accepted={}",
                     event.group_id, "official" if official else "onebot", accepted)
        if not accepted:
            raise IgnoredException("Group file already claimed within the coexistence window")

    @event_preprocessor
    async def prefer_onebot(bot: Bot, event: GroupMessageEvent) -> None:
        if not config.enabled or event.message_type != "group" or event.group_id <= 0:
            return
        content = message_text(bot, event)
        if content is None:
            return
        official = isinstance(bot, QQCompatBot)
        if official and any(segment.type != "text" for segment in bot.source.get_message()):
            # 兼容层可能已省略原消息中的非文字段，不能将剩余正文当成完整消息。
            return
        if not official and not await asyncio.to_thread(claims.has_official_group, event.group_id):
            return
        accepted = await claims.accept(event.group_id, content, official = official)
        logger.debug("群消息共存仲裁：group_id={} protocol={} accepted={}",
                     event.group_id, "official" if official else "onebot", accepted)
        if not accepted:
            raise IgnoredException("Group message already claimed within the coexistence window")
