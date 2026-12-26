"""OneBot 和 QQ 官机共用的 GsCore 群聊与私聊入口。"""

import asyncio
import functools
import hashlib
import json
import re
import sqlite3
import threading
import time
from urllib.parse import urlsplit

from nonebot import on_message
from nonebot.adapters.onebot.v11 import Bot, GroupMessageEvent, MessageEvent
from nonebot.log import logger
from nonebot.typing import T_State
from src.adapters.qq_official import QQCompatBot
from src.utils.qq_official_policy import allow_official_private
from src.utils.waves import RELAY_CONFIG, gscore_command, has_other_active_app

from . import inkar_push  # pyright: ignore[reportAttributeAccessIssue]
from .relay import replies

_QQ_IMAGE_SUFFIXES = (".qq.com", ".qq.com.cn", ".qpic.cn", ".gtimg.cn")


def _question_text(event):
    text = event.get_plaintext()
    if not text.strip().removeprefix("/").lstrip().startswith("音卡"):
        return text
    if not any(s.type == "image" for s in getattr(event, "message", ())):
        return text
    # QQ 图文消息可能把唤醒词、图片和问题分行排版。
    text = " ".join(text.replace("\r", " ").replace("\n", " ").split())
    if text.removeprefix("/").lstrip() == "音卡":
        return text + " 请描述图片内容"
    return text


def _bot_app(bot: Bot) -> str:
    return str(bot.app_id) if isinstance(bot, QQCompatBot) else str(bot.self_id)


def _is_group_event(bot: Bot, event: MessageEvent) -> bool:
    if isinstance(bot, QQCompatBot):
        return bool(bot.is_group) and getattr(event, "message_type", None) == "group"
    return (
        isinstance(event, GroupMessageEvent)
        and getattr(event, "message_type", None) == "group"
        and not getattr(event, "private_command_proxy", False)
    )


def _valid_qq_image_url(url) -> str | None:
    if not isinstance(url, str) or not url or len(url) > 8192 or re.search(r"[\s\x00-\x1f\x7f\\]", url):
        return None
    if url.startswith("//"):
        url = "https:" + url
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return None
    host = (parsed.hostname or "").lower()
    if (
        parsed.username is not None
        or parsed.password is not None
        or not host.endswith(_QQ_IMAGE_SUFFIXES)
        or not re.fullmatch(r"[a-z0-9-]+(?:\.[a-z0-9-]+)+", host)
        or parsed.netloc.lower() not in (host, host + ":443")
        or not parsed.path
        or parsed.path == "/"
    ):
        return None
    if parsed.scheme == "http":
        if port is not None:
            return None
        parsed = parsed._replace(scheme="https")
    elif parsed.scheme == "https":
        if port not in (None, 443):
            return None
    else:
        return None
    return parsed.geturl()


def _extract_media(bot: Bot, event: MessageEvent, app: str) -> list[str] | None:
    parts = getattr(event, "message", ())
    if isinstance(bot, QQCompatBot):
        source = bot.source.get_message()
        if any(s.type not in ("text", "image") for group_parts in (source, parts) for s in group_parts):
            return None
        original: list[str] = []
        for s in source:
            if s.type == "image":
                url = _valid_qq_image_url(getattr(s, "data", {}).get("url"))
                if not url:
                    return None
                original.append(url)
        images: list[str] = []
        for s in parts:
            if s.type == "image":
                url = _valid_qq_image_url(getattr(s, "data", {}).get("url"))
                if not url:
                    return None
                images.append(url)
        if images != original:
            return None
        return images
    images = []
    for s in parts:
        if s.type == "text":
            continue
        if s.type == "at" and str(getattr(s, "data", {}).get("qq", "")) == app:
            continue
        if s.type == "image":
            url = _valid_qq_image_url(getattr(s, "data", {}).get("url"))
            if not url:
                return None
            images.append(url)
            continue
        return None
    return images


def _coexistence_settings() -> tuple[bool, float, float]:
    try:
        from src.config import Config

        cfg = Config.qq_official.coexistence
        return bool(cfg.enabled), float(cfg.window_seconds), float(cfg.official_wait_seconds)
    except Exception:
        return True, 2.0, 1.0


def _identity_store():
    try:
        from src.utils.identity import get_identity_store

        return get_identity_store()
    except Exception:
        return None


def _official_apps_for_group(group_id: int) -> list[str]:
    store = _identity_store()
    if store is None:
        return []
    try:
        with store.connect() as conn:
            rows = conn.execute(
                "SELECT DISTINCT i.app_id "
                "FROM identity_bindings b "
                "JOIN identities i ON i.id = b.source_id "
                "LEFT JOIN qq_group_delivery d ON d.app_id = i.app_id AND d.openid = i.openid "
                "WHERE b.scope = 'group' AND i.scope = 'group' AND b.target_id = ? AND COALESCE(d.joined, 1) = 1",
                (group_id,),
            ).fetchall()
        return [str(row[0]) for row in rows if row and row[0]]
    except Exception:
        return []


def _active_official_app_for_group(group_id: int) -> str | None:
    for app in _official_apps_for_group(group_id):
        if inkar_push.is_active(app):
            return app
    return None


_READY_STORES: set[tuple[int, str]] = set()
_READY_STORES_LOCK = threading.Lock()


def _ensure_gscore_claim_table(conn) -> None:
    # 每次实际尝试写入是一条主记录，不同来源的副本各占一个位置。旧版的待定声明不可当作已发送。
    conn.execute(
        "CREATE TABLE IF NOT EXISTS gscore_relay_delivery ("
        "id INTEGER PRIMARY KEY, group_id INTEGER NOT NULL, fingerprint TEXT NOT NULL, "
        "received REAL NOT NULL, protocol TEXT NOT NULL, bot_app TEXT NOT NULL, "
        "actor TEXT NOT NULL, msg_id TEXT NOT NULL, directed INTEGER NOT NULL, owner_id INTEGER, "
        "UNIQUE (group_id, protocol, bot_app, actor, msg_id), UNIQUE (owner_id, protocol, bot_app))"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS gscore_delivery_lookup "
        "ON gscore_relay_delivery(group_id, fingerprint, received) WHERE owner_id IS NULL"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS gscore_delivery_expiry ON gscore_relay_delivery(received)")


def _ensure_store_ready(store, conn) -> None:
    key = (id(store), str(getattr(store, "path", "") or getattr(store, "db", "")))
    with _READY_STORES_LOCK:
        if key in _READY_STORES:
            return
    _ensure_gscore_claim_table(conn)
    with _READY_STORES_LOCK:
        if len(_READY_STORES) >= 64:
            _READY_STORES.clear()
        _READY_STORES.add(key)


def _find_delivery_owner(
    conn,
    *,
    group_id: int,
    fingerprint: str,
    received: float,
    protocol: str,
    bot_app: str,
    actor: str,
    window_seconds: float,
    directed: bool,
) -> int | None:
    # @官机 的 OneBot 副本在规则层已排除。@OneBot 可能在官机侧退化为普通群消息。
    if directed and protocol == "official":
        return None
    rows = conn.execute(
        "SELECT d.id, d.protocol, d.bot_app, d.actor, d.directed FROM gscore_relay_delivery d "
        "WHERE d.group_id=? AND d.fingerprint=? AND d.owner_id IS NULL "
        "AND d.received BETWEEN ? AND ? AND (d.protocol != ? OR d.bot_app != ?) "
        "AND NOT EXISTS (SELECT 1 FROM gscore_relay_delivery p "
        "WHERE p.owner_id=d.id AND p.protocol=? AND "
        "(p.bot_app=? OR p.actor!=? OR p.directed=1 OR ?=1)) "
        "ORDER BY (d.actor=?) DESC, d.id",
        (
            group_id,
            fingerprint,
            received - window_seconds,
            received + window_seconds,
            protocol,
            bot_app,
            protocol,
            bot_app,
            actor,
            directed,
            actor,
        ),
    )
    for row_id, other_protocol, other_app, other_actor, other_directed in rows:
        if other_directed and other_protocol == "official":
            continue
        if protocol == other_protocol and (directed or other_directed):
            continue
        if actor == other_actor and not actor.startswith("openid:"):
            return row_id
        if protocol == other_protocol:
            continue
        # 已写入的请求不随对端下线失效。只在双方都没有可用绑定时做一次弱匹配。
        if protocol == "official":
            app, qq_actor, ob_actor = bot_app, actor, other_actor
        else:
            app, qq_actor, ob_actor = other_app, other_actor, actor
        if qq_actor.startswith("openid:") and not _is_bound_in_group(conn, group_id, app, ob_actor):
            return row_id
    return None


def _is_bound_in_group(conn, group_id: int, official_app: str, onebot_actor: str) -> bool:
    if not onebot_actor.isdigit() or int(onebot_actor) >= 2**63:
        return False
    row = conn.execute(
        "SELECT 1 "
        "FROM identity_bindings bg "
        "JOIN identities g ON g.id = bg.source_id AND g.scope = 'group' "
        "JOIN identities u ON u.app_id = g.app_id AND u.scope = 'member:' || g.openid "
        "JOIN identity_bindings bu ON bu.scope = 'user' AND bu.source_id = u.id "
        "WHERE bg.scope = 'group' AND bg.target_id = ? AND g.app_id = ? AND bu.target_id = ? "
        "LIMIT 1",
        (group_id, official_app, int(onebot_actor)),
    ).fetchone()
    return row is not None


def _directed_at_self(bot: Bot, event: MessageEvent) -> bool:
    if isinstance(bot, QQCompatBot):
        from nonebot.adapters.qq.event import GroupAtMessageCreateEvent

        return isinstance(bot.source, GroupAtMessageCreateEvent)
    # OneBot 会在 matcher 运行前剥离首尾的 @自己，is_tome 也可能由昵称或引用触发。
    return any(
        seg.type == "at" and str(seg.data.get("qq")) == str(bot.self_id)
        for seg in getattr(event, "original_message", ()) or event.message
    )


def _claim_gscore_delivery(
    *,
    group_id: int,
    fingerprint: str,
    received: float,
    protocol: str,
    bot_app: str,
    actor: str,
    msg_id: str,
    window_seconds: float,
    directed: bool,
    cancelled: threading.Event,
    probe: bool = False,
) -> bool:
    if cancelled.is_set() or not inkar_push.is_active(bot_app):
        return False
    try:
        store = _identity_store()
        if store is None:
            raise RuntimeError("Identity store unavailable")
        with store.connect() as conn:
            # 网关建连后只等 6 秒读首行，不能把整个等待时间耗在身份库写锁上。
            conn.execute("PRAGMA busy_timeout=1000")
            _ensure_store_ready(store, conn)
            if probe:
                # 预检阶段先执行纯只读查询，避免官机抢占写锁与 OneBot 写入互斥；
                # 仅在确实发现已发送副本需要消耗 1-to-1 配额时才升级到写事务。
                if conn.execute(
                    "SELECT 1 FROM gscore_relay_delivery WHERE group_id=? AND protocol=? "
                    "AND bot_app=? AND actor=? AND msg_id=?",
                    (group_id, protocol, bot_app, actor, msg_id),
                ).fetchone():
                    return False
                if (
                    _find_delivery_owner(
                        conn,
                        group_id=group_id,
                        fingerprint=fingerprint,
                        received=received,
                        protocol=protocol,
                        bot_app=bot_app,
                        actor=actor,
                        window_seconds=window_seconds,
                        directed=directed,
                    )
                    is None
                ):
                    return not cancelled.is_set() and inkar_push.is_active(bot_app)
            conn.execute("BEGIN IMMEDIATE")
            # 以入站时间配对。连接耗时不应拉大两份消息的时间差，保留建连和锁等待的余量。
            conn.execute(
                "DELETE FROM gscore_relay_delivery WHERE received < ?", (time.time() - window_seconds - 20,)
            )
            if conn.execute(
                "SELECT 1 FROM gscore_relay_delivery WHERE group_id=? AND protocol=? "
                "AND bot_app=? AND actor=? AND msg_id=?",
                (group_id, protocol, bot_app, actor, msg_id),
            ).fetchone():
                return False
            owner = _find_delivery_owner(
                conn,
                group_id=group_id,
                fingerprint=fingerprint,
                received=received,
                protocol=protocol,
                bot_app=bot_app,
                actor=actor,
                window_seconds=window_seconds,
                directed=directed,
            )
            if cancelled.is_set() or not inkar_push.is_active(bot_app):
                return False
            if owner is None and probe:
                return True
            conn.execute(
                "INSERT INTO gscore_relay_delivery "
                "(group_id, fingerprint, received, protocol, bot_app, actor, msg_id, directed, owner_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (group_id, fingerprint, received, protocol, bot_app, actor, msg_id, directed, owner),
            )
            return owner is None
    except (OSError, sqlite3.Error, RuntimeError) as exc:
        # 不允许数据库故障把同一条普通消息同时放给两个协议。
        logger.warning("GsCore 共存记录不可用 ({})", type(exc).__name__)
        return (
            not cancelled.is_set()
            and inkar_push.is_active(bot_app)
            and (directed or protocol == "onebot" or not has_other_active_app(bot_app))
        )


async def _relay_messages(bot: Bot, event: MessageEvent, request: dict):
    enabled, window, wait = _coexistence_settings()
    if not enabled or request["group"] is None:
        async for part in replies(request):
            yield part
        return

    received = time.time()
    app = request["app"]
    official = isinstance(bot, QQCompatBot)
    directed = _directed_at_self(bot, event)
    cancelled = threading.Event()
    actor = request["user"]
    if official:
        uid = getattr(bot, "user_id", None)
        actor = str(uid) if type(uid) is int and uid > 0 else f"openid:{actor}"
    key = [" ".join(request["text"].split()), len(request["images"])]
    claim = functools.partial(
        _claim_gscore_delivery,
        group_id=request["group"],
        fingerprint=hashlib.sha256(json.dumps(key).encode()).hexdigest(),
        received=received,
        protocol="official" if official else "onebot",
        bot_app=app,
        actor=actor,
        msg_id=request["message"],
        window_seconds=window,
        directed=directed,
        cancelled=cancelled,
    )
    attempted = False

    async def before_write() -> bool:
        nonlocal attempted
        attempted = await asyncio.to_thread(claim)
        return attempted

    try:
        if official and not directed and has_other_active_app(app):
            if not await asyncio.to_thread(claim, probe=True):
                return
            await asyncio.sleep(max(0, min(wait, window) - (time.time() - received)))
            if not await asyncio.to_thread(claim, probe=True):
                return
        async for part in replies(request, before_write=before_write):
            yield part
    except asyncio.CancelledError:
        # to_thread 正在等待 SQLite 时，取消协程不会自动取消后台工作。
        cancelled.set()
        raise
    except OSError:
        if not attempted:
            # 另一端已完成投递时，不因本端多余建连失败向群内误报连接不可用。
            if not await asyncio.to_thread(claim, probe=True):
                return
            # 明确尚未写入时把普通群消息留给在线官机，避免副本先发一条错误提示。
            if (
                not directed
                and not official
                and await asyncio.to_thread(_active_official_app_for_group, request["group"])
            ):
                return
        raise


async def is_gscore(bot: Bot, event: MessageEvent, state: T_State) -> bool:
    if not RELAY_CONFIG.is_file():
        return False
    is_group = _is_group_event(bot, event)
    if isinstance(bot, QQCompatBot):
        group = bot.group_id if is_group else 0
        if is_group and group <= 0:
            return False
        app = _bot_app(bot)
        command = gscore_command(_question_text(event), group, app)
        if not command:
            return False
        if command.startswith("音卡"):
            if not is_group or str(bot.native.self_id) != app or getattr(event, "group_id", 0) != bot.group_id:
                return False
        images = _extract_media(bot, event, app)
        if images is None:
            return False
        state["gscore_is_group"] = is_group
        state["gscore_group"] = group if is_group else None
        state["gscore_command"] = command
        state["gscore_images"] = images
        return True
    group = event.group_id if is_group else 0
    if is_group and group <= 0:
        return False
    user_id = str(getattr(event, "user_id", ""))
    if not (user_id.isascii() and user_id.isdigit() and not user_id.startswith("0") and 5 <= len(user_id) <= 20):
        return False
    app = _bot_app(bot)
    parts = getattr(event, "message", ())
    has_foreign_at = any(s.type == "at" and str(getattr(s, "data", {}).get("qq", "")) != app for s in parts)
    text = _question_text(event)
    command = "" if has_foreign_at else gscore_command(text, group, app)
    if not command:
        # 普通群聊和其他命令不查身份库。只有可能触发原生音卡的副本才查询本群在线官机。
        if is_group and text.strip().removeprefix("/").lstrip().startswith("音卡") and gscore_command(text, group):
            official_app = await asyncio.to_thread(_active_official_app_for_group, group)
            if official_app and gscore_command(text, group, official_app).startswith("音卡"):
                state["gscore_swallow"] = True
                state["gscore_is_group"] = True
                state["gscore_group"] = group
                return True
        return False
    if command.startswith("音卡") and not is_group:
        return False
    images = _extract_media(bot, event, app)
    if images is None:
        return False
    state["gscore_is_group"] = is_group
    state["gscore_group"] = group if is_group else None
    state["gscore_command"] = command
    state["gscore_images"] = images
    return True


gscore = allow_official_private(on_message(rule=is_gscore, priority=4, block=True))


@gscore.handle()
async def forward(bot: Bot, event: MessageEvent, state: T_State):
    if state.get("gscore_swallow"):
        return
    group = state.get("gscore_group")
    images = state.get("gscore_images", [])
    official = isinstance(bot, QQCompatBot)
    request = {
        "app": _bot_app(bot),
        "user": bot.source.get_user_id() if official else str(event.user_id),
        "group": group,
        "message": str(bot.source.id) if official else str(event.message_id),
        "text": state["gscore_command"],
        "to_me": bot.source.is_tome() if official else event.is_tome(),
        "images": images,
    }
    try:
        async for message in _relay_messages(bot, event, request):
            if not inkar_push.is_active(request["app"]):
                return
            await bot.send(event, message)
    except (OSError, TimeoutError, ValueError, RuntimeError) as exc:
        if not inkar_push.is_active(request["app"]) or state["gscore_command"].startswith("音卡"):
            return
        logger.warning("GsCore 转发失败 ({})", type(exc).__name__)
        await gscore.finish("GsCore 连接暂时不可用，请稍后再试。")
