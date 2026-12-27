"""官机入口与双协议仲裁共用 GsCore 前缀。保留已有专线的文件位置。"""

import json
import re
from functools import lru_cache
from pathlib import Path

CONFIG_DIR = Path.home() / ".config" / "inkar-waves"
RELAY_CONFIG = CONFIG_DIR / "wg" / "endpoint.json"
PREFIX_CONFIG = CONFIG_DIR / "prefixes.json"


@lru_cache(maxsize=1)
def _rules(raw: str) -> tuple[list[str], dict[str, list[str]]]:
    config = json.loads(raw)
    prefixes = config["prefixes"]
    words = config.get("english_words", {})
    if not isinstance(prefixes, list) or not all(
        (p == "音卡" or re.fullmatch(r"[a-z0-9]{1,16}", p)) for p in prefixes
    ):
        raise ValueError("无效的 GsCore 前缀")
    if not isinstance(words, dict) or not all(isinstance(v, list) for v in words.values()):
        raise ValueError("无效的英文命令列表")
    return sorted(prefixes, key=len, reverse=True), words


ACTIVE_APPS: set[str] = set()


def _load_rules() -> tuple[list[str], dict[str, list[str]]] | None:
    try:
        return _rules(PREFIX_CONFIG.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, TypeError, KeyError):
        return None


def _remote_active(*, app: str | None = None, exclude: str | None = None) -> bool:
    if not RELAY_CONFIG.is_file():
        return False
    try:
        import fcntl
    except ImportError:
        return False
    directory = RELAY_CONFIG.parent
    paths = (directory / f".push-{app}.lock",) if app else directory.glob(".push-*.lock")
    for path in paths:
        other = path.name[len(".push-") : -len(".lock")]
        if other == exclude or not re.fullmatch(r"[1-9][0-9]{0,19}", other):
            continue
        try:
            # 多个读者同时探测空闲锁时不能互相误判为已就绪。
            with path.open("rb") as handle:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                except BlockingIOError:
                    return True
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            continue
    return False


def is_active(app: str | None = None) -> bool:
    if not RELAY_CONFIG.is_file():
        return False
    if app is None:
        return bool(ACTIVE_APPS) or _remote_active()
    if not re.fullmatch(r"[1-9][0-9]{0,19}", app):
        return False
    return app in ACTIVE_APPS or _remote_active(app=app)


def has_other_active_app(exclude_app: str) -> bool:
    if not RELAY_CONFIG.is_file():
        return False
    return any(app != exclude_app for app in ACTIVE_APPS) or _remote_active(exclude=exclude_app)


def gscore_command(text: str, group: int | None = None, app: str | None = None) -> str:
    # 关闭或断线时连同上游 coexistence.py 一起放行，不认领、不上送。
    text = text.strip().removeprefix("/").lstrip()
    if not text or not (text.startswith("音卡") or (text[0].isascii() and text[0].isalnum())):
        return ""
    if not is_active(app):
        return ""
    if text.startswith("音卡"):
        import unicodedata

        # 此处只做传输校验。是否允许长问题和多行正文由网关按群授权决定。
        text = text.replace("\r\n", "\n")
        if len(text) > 4096 or any(
            c != "\n" and unicodedata.category(c).startswith(("C", "Zl", "Zp")) for c in text
        ):
            return ""
        rules = _load_rules()
        if rules is None:
            return ""
        prefixes, _ = rules
        if (
            "音卡" not in prefixes
            or (group is not None and (type(group) is not int or not 0 < group < 2**63))
            or (app is not None and not re.fullmatch(r"[1-9][0-9]{0,19}", app))
        ):
            return ""
        if re.fullmatch(r"音卡\s+(?:帮助|help)", text, re.I):
            return ""
        query = re.sub(r"^[\s,，、:：!！]+", "", text[2:]).strip()
        if not query or re.match(r"帮助[a-z]", query, re.I):
            return ""
        return text
    rules = _load_rules()
    if rules is None:
        return ""
    prefixes, words = rules
    for prefix in prefixes:
        if text[: len(prefix)].lower() != prefix:
            continue
        tail = text[len(prefix) :]
        if tail.startswith(".") or (prefix == "ww" and tail.lower().startswith("w")):
            return ""
        body = tail.strip()
        # 过滤 endpoint、end of 等普通英文，同时支持 endhelp 和 end 帮助。
        if prefix in words:
            if not body:
                return ""
            token = re.match(r"[A-Za-z]+", body)
            if token and token[0].lower() not in words[prefix]:
                return ""
        return prefix + body
    return ""
