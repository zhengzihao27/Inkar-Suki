import asyncio
import base64
import json
import re
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from ipaddress import IPv4Address
from urllib.parse import urlsplit

from nonebot.adapters.onebot.v11 import Message, MessageSegment
from src.utils.waves import RELAY_CONFIG, is_active


def _valid_image_link(url: str) -> bool:
    # 仅将 GSCore 输出的规范 HTTPS 链接作为图片段交给平台，转发器不下载资源。
    if len(url) > 8192 or not url.startswith("https://") or re.search(r"[\s\x00-\x1f\x7f\\\ud800-\udfff]", url):
        return False
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    host = (parsed.hostname or "").lower()
    return bool(
        len(host) <= 253
        and re.fullmatch(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}", host)
        and not host.endswith(
            (".local", ".localhost", ".internal", ".lan", ".home", ".onion", ".home.arpa", ".localdomain")
        )
        and host != "home.arpa"
        and parsed.netloc.lower() in (host, host + ":443")
        and parsed.path not in ("", "/")
    )


def _valid_image(value: str) -> bool:
    if not value.startswith("base64://"):
        return _valid_image_link(value)
    if len(value) > (12 << 20) + 9:
        return False
    raw = base64.b64decode(value[9:], validate=True)
    return raw.startswith((b"\xff\xd8\xff", b"\x89PNG\r\n\x1a\n", b"GIF87a", b"GIF89a")) or (
        raw.startswith(b"RIFF") and raw[8:12] == b"WEBP"
    )


def _game_message(parts: list[dict[str, str]]) -> Message:
    """游戏命令独立使用原有图文数组，不套用音卡的被动回复限额。"""
    if not isinstance(parts, list):
        raise ValueError("无效游戏回复")
    message = Message()
    for item in parts:
        if not isinstance(item, dict):
            continue
        if isinstance(text := item.get("text"), str):
            message.append(MessageSegment.text(text))
        elif isinstance(image := item.get("image"), str) and (
            image.startswith("base64://") or _valid_image_link(image)
        ):
            message.append(MessageSegment.image(image))
    return message


def render(parts: list[dict[str, str]], *, request: dict) -> Message:
    """只渲染已知消息段。OneBot 的 @ 和引用必须绑定本次请求的发送者和原消息。"""
    onebot = request["protocol"] == "onebot"
    if not isinstance(parts, list) or not parts:
        raise ValueError("无效回复")
    if len(parts) > (32 if onebot else 1):
        raise ValueError("回复消息段过多")
    message = Message()
    has_content = False
    reply = None
    for item in parts:
        if not isinstance(item, dict) or len(item) != 1:
            raise ValueError("无效回复消息段")
        kind, value = next(iter(item.items()))
        if not isinstance(value, str):
            raise ValueError("无效回复内容")
        if kind == "text" and "\x00" not in value and len(value.encode()) <= 32768:
            message.append(MessageSegment.text(value))
            has_content |= bool(value.strip())
        elif kind == "image" and _valid_image(value):
            message.append(MessageSegment.image(value))
            has_content = True
        elif onebot and kind == "at" and value == request["user"] and re.fullmatch(r"[1-9][0-9]{4,19}", value):
            message.append(MessageSegment.at(value))
        elif (
            onebot
            and kind == "reply"
            and value == request["message"]
            and reply is None
            and re.fullmatch(r"-?[1-9][0-9]{0,18}", value)
            and -(2**63) <= int(value) < 2**63
        ):
            reply = MessageSegment.reply(int(value))
        else:
            raise ValueError("不支持或越界的回复消息段")
    if not has_content:
        raise ValueError("回复没有可显示内容")
    if reply is not None:
        message.insert(0, reply)
    return message


async def _connect() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """专线只使用指定的 WireGuard 接口，双向验证证书，不回退到公网。"""
    directory = RELAY_CONFIG.parent
    config = json.loads(RELAY_CONFIG.read_text(encoding="utf-8"))
    host = str(IPv4Address(config["server"]))
    source = str(IPv4Address(config["client"]))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.load_verify_locations(cafile=directory / "server.crt")
    context.load_cert_chain(directory / "client.crt", directory / "client.key")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.setblocking(False)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BINDTODEVICE, config["interface"].encode("ascii") + b"\0")
        sock.bind((source, 0))
        await asyncio.get_running_loop().sock_connect(sock, (host, config["port"]))
        return await asyncio.open_connection(sock=sock, ssl=context, server_hostname=host, limit=25 << 20)
    except BaseException:
        sock.close()
        raise


async def replies(
    request: dict, *, before_write=None, deliver: Callable[[Message], Awaitable[str | None]] | None = None
) -> AsyncIterator[Message]:
    question = request["text"].startswith("音卡")
    if question and (
        type(request.get("v")) is not int
        or request["v"] != 2
        or request.get("protocol") not in ("official", "onebot")
        or type(request.get("group")) is not int
        or not 0 < request["group"] < 2**63
        or deliver is None
    ):
        raise ValueError("无效的音卡请求")
    body = json.dumps(request, ensure_ascii=False).encode() + b"\n"
    if len(body) > 32768:
        raise ValueError("消息过长")
    if not is_active(request["app"]):
        return
    try:
        reader, writer = await asyncio.wait_for(_connect(), 8)
    except (KeyError, TypeError, OverflowError) as exc:
        raise ValueError("GsCore 专线配置无效") from exc
    except asyncio.TimeoutError as exc:  # noqa: UP041 - Inkar-Suki supports Python 3.10
        raise TimeoutError("GsCore 专线连接超时") from exc
    try:
        if not is_active(request["app"]):
            return
        if before_write is not None and not await before_write():
            return
        writer.write(body)
        await asyncio.wait_for(writer.drain(), 8)
        deadline = asyncio.get_running_loop().time() + 240
        remaining = 5 if request.get("protocol") == "official" else 16
        while True:
            timeout = deadline - asyncio.get_running_loop().time()
            line = await asyncio.wait_for(reader.readline(), timeout)
            if not line:
                break
            packet = json.loads(line)
            if not question:
                if message := _game_message(packet):
                    yield message
                continue
            if (
                not isinstance(packet, dict)
                or set(packet) != {"v", "parts", "echo"}
                or type(packet["v"]) is not int
                or packet["v"] != 2
                or len(line) > 24 << 20
            ):
                raise ValueError("无效的回复帧")
            echo = packet["echo"]
            if echo is not None and (not isinstance(echo, str) or not re.fullmatch(r"[1-9][0-9]{0,19}", echo)):
                raise ValueError("无效的回复标识")
            message = render(packet["parts"], request=request)
            assert deliver is not None
            mid = await asyncio.wait_for(deliver(message), deadline - asyncio.get_running_loop().time())
            if echo is not None:
                writer.write(json.dumps({"echo": echo, "message_id": mid}).encode() + b"\n")
                await asyncio.wait_for(writer.drain(), 5)
            remaining -= 1
            if mid is None or not remaining:
                return
    except asyncio.TimeoutError as exc:  # noqa: UP041 - Inkar-Suki supports Python 3.10
        raise TimeoutError("GsCore 专线响应超时") from exc
    finally:
        writer.close()
        with suppress(OSError, asyncio.TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), 3)
