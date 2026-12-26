"""Loaded beside the existing Inkar waves relay for both QQ official and OneBot v11 bots."""

import asyncio
import base64
import json
import re
import time
from contextlib import suppress

try:
    import fcntl
except ImportError:
    fcntl = None

from nonebot import get_driver
from nonebot.adapters.onebot.v11 import Bot as OneBot
from nonebot.adapters.onebot.v11 import Message, MessageSegment
from nonebot.adapters.qq import Bot as QQBot
from nonebot.log import logger
from src.adapters.qq_official.proactive import send_group_subscription
from src.utils.identity import get_identity_store
from src.utils.waves import ACTIVE_APPS, RELAY_CONFIG
from src.utils.waves import is_active as is_active

from .relay import _connect  # pyright: ignore[reportMissingImports]

_ONEBOT_RECEIPT_RE = re.compile(r"-?[1-9][0-9]{0,18}")
_GROUP_ID_RE = re.compile(r"[1-9][0-9]{0,18}")
_GROUP_CACHE_TTL = 60.0
_GROUP_REFRESH_MIN_AGE = 5.0
_OWNER_RETRY_SECONDS = 1.0
_RECONNECT_SECONDS = 8.0
_OWNER_CONTENDED = object()

_workers = {}
_sessions = {}
_group_cache: dict[str, tuple[frozenset[int], float]] = {}
_group_error_until: dict[str, float] = {}


class _SkipDelivery(Exception):
    """Bot is not confirmed to belong to the target group; no platform send was attempted."""


def _is_onebot(bot) -> bool:
    if not isinstance(bot, OneBot):
        return False
    try:
        from src.adapters.qq_official import QQCompatBot
    except ImportError:
        return type(bot).__name__ != "QQCompatBot" and "app_id" not in vars(bot)
    return not isinstance(bot, QQCompatBot)


def _is_push_bot(bot) -> bool:
    return isinstance(bot, QQBot) or _is_onebot(bot)


def _parse_onebot_receipt(result) -> str | None:
    mid = result.get("message_id") if isinstance(result, dict) else getattr(result, "message_id", None)
    if isinstance(mid, bool):
        return None
    if isinstance(mid, int):
        if mid == 0 or not -(2**63) <= mid < 2**63:
            return None
        return str(mid)
    if isinstance(mid, str) and _ONEBOT_RECEIPT_RE.fullmatch(mid):
        value = int(mid)
        if -(2**63) <= value < 2**63:
            return mid
    return None


async def _onebot_in_group(bot, group_id: int) -> bool:
    app = str(bot.self_id)
    now = time.monotonic()
    cached = _group_cache.get(app)
    if cached is not None:
        groups, updated = cached
        if group_id in groups and now - updated < _GROUP_CACHE_TTL:
            return True
        if group_id not in groups and now - updated < _GROUP_REFRESH_MIN_AGE:
            return False
    if now < _group_error_until.get(app, 0.0):
        return False
    try:
        raw_groups = await asyncio.wait_for(bot.get_group_list(), 10)
    except Exception:
        _group_error_until[app] = time.monotonic() + _GROUP_REFRESH_MIN_AGE
        return False
    if not isinstance(raw_groups, list):
        _group_error_until[app] = time.monotonic() + _GROUP_REFRESH_MIN_AGE
        return False
    _group_error_until.pop(app, None)
    parsed: set[int] = set()
    for item in raw_groups:
        gid = item.get("group_id") if isinstance(item, dict) else getattr(item, "group_id", None)
        if type(gid) is int and 0 < gid < 2**63:
            parsed.add(gid)
        elif isinstance(gid, str) and _GROUP_ID_RE.fullmatch(gid) and int(gid) < 2**63:
            parsed.add(int(gid))
    frozen = frozenset(parsed)
    _group_cache[app] = (frozen, time.monotonic())
    return group_id in frozen


class _Receipt:
    """Delegate upload and sending to the existing QQ bot, capturing only its receipt."""

    def __init__(self, native):
        self.native = native
        self.message_id = None

    def __getattr__(self, key):
        return getattr(self.native, key)

    async def post_group_messages(self, **kwargs):
        result = await self.native.post_group_messages(**kwargs)
        mid = result.get("id") if isinstance(result, dict) else getattr(result, "id", None)
        if mid:
            self.message_id = str(mid)
        return result


def _render(items, group=None):
    # One official message per receipt. Never deserialize arbitrary CQ codes or paths.
    if not isinstance(items, list) or not 1 <= len(items) <= 32:
        raise ValueError
    text = ""
    image = None
    for item in items:
        if not isinstance(item, dict):
            raise ValueError
        kind, value = item["type"], item["data"]
        if kind in ("image_size", "at"):
            continue
        if kind == "group":
            if group is not None and str(value) != str(group):
                raise ValueError
            continue
        if not isinstance(value, str):
            raise ValueError
        if kind == "text":
            text += value
            if len(text) > 8192 or "\0" in value:
                raise ValueError
        elif kind == "image" and image is None:
            raw = value.removeprefix("base64://")
            if len(raw) > 12 << 20:
                raise ValueError
            binary = base64.b64decode(raw, validate=True)
            if not (
                binary.startswith((b"\xff\xd8\xff", b"\x89PNG\r\n\x1a\n", b"GIF87a", b"GIF89a"))
                or (binary.startswith(b"RIFF") and binary[8:12] == b"WEBP")
            ):
                raise ValueError
            image = MessageSegment.image("base64://" + raw)
        else:
            raise ValueError
    message = Message()
    if text.strip():
        message.append(MessageSegment.text(text))
    if image is not None:
        message.append(image)
    if not message:
        raise ValueError
    return message


def _official_destination(app, group_id: int):
    identities = get_identity_store()
    resolved = identities.resolve("group", group_id)
    if type(resolved) is not int or resolved <= 0:
        raise _SkipDelivery
    target = identities.lookup(app, "group", resolved)
    if target is None or identities.group_delivery_block(app, target) is not None:
        raise _SkipDelivery
    return identities, resolved


async def _deliver(bot, packet):
    group = packet["target_id"]
    if (
        packet["op"] != "inkar.push.v1"
        or packet["bot_id"] != "qqgroup"
        or packet["bot_self_id"] != str(bot.self_id)
        or packet["target_type"] != "group"
        or packet["source"] not in ("subscription", "ai")
        or not _GROUP_ID_RE.fullmatch(group)
        or int(group) >= 2**63
    ):
        raise ValueError
    message = _render(packet["content"], group)
    group_id = int(group)
    if _is_onebot(bot):
        if not await _onebot_in_group(bot, group_id):
            raise _SkipDelivery
        result = await bot.send_group_msg(group_id=group_id, message=message)
        return _parse_onebot_receipt(result)
    identities, resolved = await asyncio.to_thread(_official_destination, bot.self_id, group_id)
    receipt = _Receipt(bot)
    handled = await send_group_subscription(
        receipt, identities, resolved, "GSCore-" + packet["source"], message, ""
    )
    # The existing sender also returns True for a duplicate. Never invent a QQ id.
    return receipt.message_id if handled else None


async def _write(writer, value):
    writer.write(json.dumps(value).encode() + b"\n")
    await asyncio.wait_for(writer.drain(), 5)


def _acquire_push_lock(app: str, *, owner: bool = False):
    if fcntl is None or not re.fullmatch(r"[1-9][0-9]{0,19}", app) or not RELAY_CONFIG.is_file():
        return None
    name = f".owner-{app}.lock" if owner else f".push-{app}.lock"
    path = RELAY_CONFIG.parent / name
    handle = None
    try:
        handle = path.open("a+b")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return handle
    except OSError:
        if handle is not None:
            with suppress(OSError):
                handle.close()
        return None


def _release_push_lock(handle) -> None:
    if handle is None:
        return
    try:
        if fcntl is not None:
            with suppress(OSError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        with suppress(OSError):
            handle.close()


async def _session(bot):
    app = str(bot.self_id)
    if not re.fullmatch(r"[1-9][0-9]{0,19}", app):
        return None
    # 网关收到 OPEN 就会取消同号旧连接。先选出唯一建连者，握手完成后才发布就绪锁。
    owner = _acquire_push_lock(app, owner=True)
    if fcntl is not None and owner is None:
        return _OWNER_CONTENDED
    try:
        await _connected_session(bot, app)
    finally:
        _release_push_lock(owner)
    return None


async def _connected_session(bot, app: str):
    protocol = "onebot" if _is_onebot(bot) else "official"
    reader, writer = await asyncio.wait_for(_connect(), 8)
    lock_handle = None
    token = object()
    try:
        await _write(writer, {"op": "inkar.push.open.v1", "app": app, "protocol": protocol})
        ready = await asyncio.wait_for(reader.readline(), 5)
        if not ready or json.loads(ready) != {"op": "inkar.push.ready.v1"}:
            return
        if not RELAY_CONFIG.is_file():
            return
        if fcntl is not None:
            for _ in range(5):
                lock_handle = _acquire_push_lock(app)
                if lock_handle is not None:
                    break
                await asyncio.sleep(0.2)
            if lock_handle is None:
                logger.warning("GSCore 推送锁获取失败，稍后重试 (app={})", app)
                return
        _sessions[app] = token
        ACTIVE_APPS.add(app)
        while RELAY_CONFIG.is_file():
            line = await asyncio.wait_for(reader.readline(), 35)
            if not line or not RELAY_CONFIG.is_file():
                return
            packet = json.loads(line)
            if packet == {"op": "ping"}:
                writer.write(b"pong\n")
                await asyncio.wait_for(writer.drain(), 5)
                continue
            echo = packet["echo"]
            if not re.fullmatch("push-[0-9a-f]{32}", echo):
                return
            ack: dict[str, object] = {"echo": echo, "id": None}
            try:
                ack["id"] = await asyncio.wait_for(_deliver(bot, packet), 75)
            except _SkipDelivery:
                ack["skip"] = True
            except Exception as error:
                logger.warning("GSCore 主动投递未确认 ({})", type(error).__name__)
            await _write(writer, ack)
    finally:
        if _sessions.get(app) is token:
            _sessions.pop(app, None)
            ACTIVE_APPS.discard(app)
        _release_push_lock(lock_handle)
        writer.close()
        with suppress(OSError, asyncio.TimeoutError, TimeoutError):  # noqa: UP041
            await asyncio.wait_for(writer.wait_closed(), 3)


async def _listen(bot):
    while True:
        delay = _RECONNECT_SECONDS
        try:
            if RELAY_CONFIG.is_file():
                if await _session(bot) is _OWNER_CONTENDED:
                    delay = _OWNER_RETRY_SECONDS
        except ConnectionRefusedError:
            # 面板停用时网关不监听；只做恢复探测，不上传业务数据。
            pass
        except Exception as error:
            logger.warning("GSCore 推送连接中断 ({})", type(error).__name__)
        await asyncio.sleep(delay)


@get_driver().on_bot_connect
async def start_push(bot):
    if _is_push_bot(bot) and id(bot) not in _workers:
        _workers[id(bot)] = asyncio.create_task(_listen(bot))


@get_driver().on_bot_disconnect
async def stop_push(bot):
    if _is_onebot(bot):
        app = str(bot.self_id)
        _group_cache.pop(app, None)
        _group_error_until.pop(app, None)
    task = _workers.pop(id(bot), None)
    if task:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
