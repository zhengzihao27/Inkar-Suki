import asyncio
import json
import socket
import ssl
from collections.abc import AsyncIterator
from contextlib import suppress
from ipaddress import IPv4Address

from nonebot.adapters.onebot.v11 import Message, MessageSegment
from src.utils.waves import RELAY_CONFIG, is_active


def render(parts: list[dict[str, str]]) -> Message:
    message = Message()
    for item in parts:
        if "text" in item:
            message.append(MessageSegment.text(item["text"]))
        elif item.get("image", "").startswith(("base64://", "https://")):
            message.append(MessageSegment.image(item["image"]))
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


async def replies(request: dict, *, before_write=None) -> AsyncIterator[Message]:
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
        while True:
            timeout = deadline - asyncio.get_running_loop().time()
            line = await asyncio.wait_for(reader.readline(), timeout)
            if not line:
                break
            message = render(json.loads(line))
            if message:
                yield message
    except asyncio.TimeoutError as exc:  # noqa: UP041 - Inkar-Suki supports Python 3.10
        raise TimeoutError("GsCore 专线响应超时") from exc
    finally:
        writer.close()
        with suppress(OSError, asyncio.TimeoutError):
            await asyncio.wait_for(writer.wait_closed(), 3)
