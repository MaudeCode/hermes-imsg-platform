"""iMessage platform adapter using the local imsg CLI.

The adapter is packaged as a Hermes user plugin, so it does not patch core
gateway files. It is based on ClawPlexDFW/hermes-imessage-adapter's proven
imsg watch/RPC flow, reshaped for Hermes' plugin registry.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import time
from typing import Any, Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)

logger = logging.getLogger(__name__)

PLATFORM_NAME = "imsg"
DEFAULT_DB_PATH = "~/Library/Messages/chat.db"
MAX_MESSAGE_LENGTH = 4000
AUTO_THREAD_RICH_TIMEOUT = 8.0
PLAIN_SEND_TIMEOUT = 20.0
BRIDGE_STATUS_TIMEOUT = 5.0
BRIDGE_LAUNCH_TIMEOUT = 20.0
BRIDGE_READY_TTL = 60.0

CHAT_ROWID_BY_IDENTIFIER: dict[str, int] = {}
CHAT_GUID_BY_ROWID: dict[str, str] = {}
MESSAGE_GUID_BY_ROWID: dict[str, str] = {}

_PHONE_RE = re.compile(r"\+?\d{7,15}")
_EMAIL_RE = re.compile(r"[\w.+-]+@[\w.-]+\.[\w.]+")
_TAPBACK_ALIASES = {
    "❤️": "love",
    "❤": "love",
    "heart": "love",
    "love": "love",
    "👍": "like",
    "+1": "like",
    "like": "like",
    "thumbsup": "like",
    "👎": "dislike",
    "-1": "dislike",
    "dislike": "dislike",
    "thumbsdown": "dislike",
    "😂": "laugh",
    "🤣": "laugh",
    "haha": "laugh",
    "laugh": "laugh",
    "‼️": "emphasize",
    "!!": "emphasize",
    "emphasis": "emphasize",
    "emphasize": "emphasize",
    "❓": "question",
    "?": "question",
    "question": "question",
}
_REPLY_THREADING_MODES = {"explicit", "always", "never"}


def _imsg_platform() -> Platform:
    return Platform(PLATFORM_NAME)


def _redact(text: str) -> str:
    text = _PHONE_RE.sub("[REDACTED]", str(text or ""))
    return _EMAIL_RE.sub("[REDACTED]", text)


def _coerce_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _coerce_float(value: Any, default: float) -> float:
    if value is None:
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _normalize_reply_threading(value: Any, *, legacy_rich_replies: Any = None) -> str:
    if value is None:
        return "always" if _coerce_bool(legacy_rich_replies, False) else "explicit"
    normalized = str(value).strip().lower().replace("-", "_")
    aliases = {
        "true": "always",
        "yes": "always",
        "on": "always",
        "1": "always",
        "threaded": "always",
        "threads": "always",
        "false": "never",
        "no": "never",
        "off": "never",
        "0": "never",
        "disabled": "never",
        "none": "never",
        "manual": "explicit",
        "when_requested": "explicit",
        "requested": "explicit",
    }
    normalized = aliases.get(normalized, normalized)
    return normalized if normalized in _REPLY_THREADING_MODES else "explicit"


def _normalize_phone(raw: str) -> str:
    cleaned = re.sub(r"[\s\-().]", "", str(raw or ""))
    if cleaned and not cleaned.startswith("+"):
        cleaned = f"+{cleaned}"
    return cleaned


def _discover_imsg_path() -> str:
    override = os.getenv("IMSG_CLI") or os.getenv("IMSG_CLI_PATH")
    if override:
        return os.path.expanduser(override)
    found = shutil.which("imsg")
    if found:
        return found
    for candidate in (
        "/opt/homebrew/bin/imsg",
        "/usr/local/bin/imsg",
        "/opt/local/bin/imsg",
    ):
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return "imsg"


def check_imsg_requirements() -> bool:
    cli = _discover_imsg_path()
    try:
        result = subprocess.run(
            [cli, "--version"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        return result.returncode == 0
    except Exception:
        return False


def _env_extra() -> dict[str, Any]:
    extra: dict[str, Any] = {}
    for env_name, key in (
        ("IMSG_CLI", "cli_path"),
        ("IMSG_CLI_PATH", "cli_path"),
        ("IMSG_DB_PATH", "db_path"),
        ("IMSG_CHAT_ID", "chat_id"),
        ("IMSG_ALLOWED_GROUP_IDS", "allowed_group_ids"),
        ("IMSG_REPLY_THREADING", "reply_threading"),
        ("IMSG_REPLY_THREADING_TIMEOUT_SECONDS", "reply_threading_timeout_seconds"),
        ("IMSG_PLAIN_SEND_TIMEOUT_SECONDS", "plain_send_timeout_seconds"),
        ("IMSG_DEFAULT_SERVICE", "default_service"),
    ):
        value = os.getenv(env_name)
        if value:
            extra[key] = value
    for env_name, key in (
        ("IMSG_ENABLE_REACTIONS", "enable_reactions"),
        ("IMSG_ENABLE_ATTACHMENTS", "enable_attachments"),
        ("IMSG_UNICODE_FORMAT", "unicode_format"),
        ("IMSG_SEND_TYPING", "send_typing"),
        ("IMSG_AUTO_LAUNCH_BRIDGE", "auto_launch_bridge"),
        ("IMSG_ENABLED", "enabled"),
    ):
        value = os.getenv(env_name)
        if value is not None:
            extra[key] = _coerce_bool(value)
    return extra


def _env_enablement() -> Optional[dict]:
    if not _coerce_bool(os.getenv("IMSG_ENABLED")):
        return None
    return {"enabled": True, **_env_extra()}


def _apply_yaml_config(yaml_cfg: dict, platform_cfg: dict) -> Optional[dict]:
    raw = yaml_cfg.get(PLATFORM_NAME)
    if not isinstance(raw, dict):
        return None

    extra: dict[str, Any] = {}
    copied_keys = {
        "allowed_group_ids",
        "chat_id",
        "cli_path",
        "db_path",
        "default_reaction",
        "enable_attachments",
        "enable_reactions",
        "mark_read",
        "plain_send_timeout_seconds",
        "auto_launch_bridge",
        "default_service",
        "reply_threading",
        "reply_threading_timeout_seconds",
        "send_typing",
        "state_path",
        "use_rich_replies",
        "unicode_format",
    }
    for key in copied_keys:
        if key in raw:
            extra[key] = raw[key]

    if "enabled" in raw:
        extra["enabled"] = _coerce_bool(raw.get("enabled"))
        platform_cfg["enabled"] = extra["enabled"]

    # Authz still consumes the normal platform allowlist env vars. Let YAML own
    # the user-facing config while preserving explicit env precedence.
    allowed_users = raw.get("allowed_users")
    if allowed_users and not os.getenv("IMSG_ALLOWED_USERS"):
        if isinstance(allowed_users, list):
            os.environ["IMSG_ALLOWED_USERS"] = ",".join(str(v) for v in allowed_users)
        else:
            os.environ["IMSG_ALLOWED_USERS"] = str(allowed_users)
    if "allow_all_users" in raw and not os.getenv("IMSG_ALLOW_ALL_USERS"):
        os.environ["IMSG_ALLOW_ALL_USERS"] = (
            "true" if _coerce_bool(raw.get("allow_all_users")) else "false"
        )

    home_channel = raw.get("home_channel")
    if isinstance(home_channel, dict):
        extra["home_channel"] = home_channel
    elif home_channel and not os.getenv("IMSG_HOME_CHANNEL"):
        os.environ["IMSG_HOME_CHANNEL"] = str(home_channel)

    return extra


def _is_connected(config: PlatformConfig) -> bool:
    extra = config.extra or {}
    return bool(config.enabled or extra.get("enabled"))


def _render_markdown_for_imessage(text: str) -> str:
    """Render a small markdown subset to plain iMessage-friendly text."""
    if not text:
        return text
    text = re.sub(r"\[([^\]\n]+)\]\(([^)\n]+)\)", r"\1 (\2)", text)
    text = re.sub(r"\*\*([^*\n]+)\*\*", r"\1", text)
    text = re.sub(r"__([^_\n]+)__", r"\1", text)
    text = re.sub(r"(?<!\*)\*([^*\n]+)\*(?!\*)", r"\1", text)
    text = re.sub(r"(?<!\w)_([^_\n]+)_(?!\w)", r"\1", text)
    text = re.sub(r"~~([^~\n]+)~~", r"\1", text)
    return text


def _message_id_from_payload(payload: dict[str, Any]) -> str:
    for key in ("id", "message_id", "messageId", "guid", "message_guid", "messageGuid"):
        value = payload.get(key)
        if value:
            return str(value)
    result = payload.get("result")
    if isinstance(result, dict):
        return _message_id_from_payload(result)
    return ""


def _metadata_get(metadata: Optional[dict[str, Any]], *keys: str) -> Any:
    if not metadata:
        return None
    containers: list[dict[str, Any]] = [metadata]
    nested = metadata.get("imsg")
    if isinstance(nested, dict):
        containers.insert(0, nested)
    for container in containers:
        for key in keys:
            if key in container and container[key] is not None:
                return container[key]
    return None


def _metadata_bool(
    metadata: Optional[dict[str, Any]],
    default: bool,
    *keys: str,
) -> bool:
    value = _metadata_get(metadata, *keys)
    if value is None:
        return default
    return _coerce_bool(value, default)


def _metadata_has_rich_send(
    metadata: Optional[dict[str, Any]],
    *,
    include_reply: bool = True,
) -> bool:
    keys = [
        "effect",
        "imsg_effect",
        "subject",
        "format",
        "format_ranges",
        "file",
        "file_path",
        "no_dd_scan",
        "part",
    ]
    if include_reply:
        keys.extend(["reply_to", "reply_to_guid"])
    has_feature = any(
        _metadata_get(metadata, key) is not None
        for key in keys
    )
    return has_feature or _metadata_bool(metadata, False, "force_rich", "rich")


def _is_chat_guid(value: str) -> bool:
    return (
        value.startswith("iMessage;-;")
        or value.startswith("SMS;-;")
        or value.startswith("any;-;")
    )


async def _run_imsg(
    cli_path: str,
    args: list[str],
    *,
    timeout: float = 15.0,
) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        cli_path,
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        await _kill_process_group(proc)
        return -1, "", f"imsg {args[0] if args else ''} timed out after {timeout}s"
    return (
        proc.returncode or 0,
        stdout.decode("utf-8", errors="replace").strip(),
        stderr.decode("utf-8", errors="replace").strip(),
    )


async def _kill_process_group(proc: asyncio.subprocess.Process) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    try:
        await asyncio.wait_for(proc.wait(), timeout=2.0)
    except Exception:
        pass


class ImsgAdapter(BasePlatformAdapter):
    """Hermes gateway adapter for local iMessage delivery through imsg."""

    platform_name = PLATFORM_NAME
    SUPPORTS_MESSAGE_EDITING = False
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH

    def __init__(self, config: PlatformConfig):
        super().__init__(config, _imsg_platform())
        extra = {**(config.extra or {}), **_env_extra()}
        self.cli_path = os.path.expanduser(str(extra.get("cli_path") or _discover_imsg_path()))
        self.db_path = os.path.expanduser(str(extra.get("db_path") or DEFAULT_DB_PATH))
        self.chat_id = str(extra.get("chat_id") or "").strip()
        self.enable_reactions = _coerce_bool(extra.get("enable_reactions"), True)
        self.enable_attachments = _coerce_bool(extra.get("enable_attachments"), True)
        self.unicode_format = _coerce_bool(extra.get("unicode_format"), True)
        self.send_typing_enabled = _coerce_bool(extra.get("send_typing"), True)
        self.mark_read_enabled = _coerce_bool(extra.get("mark_read"), True)
        self.reply_threading = _normalize_reply_threading(
            extra.get("reply_threading"),
            legacy_rich_replies=extra.get("use_rich_replies"),
        )
        self.use_rich_replies = self.reply_threading == "always"
        self.auto_thread_timeout = max(
            1.0,
            _coerce_float(
                extra.get("reply_threading_timeout_seconds"),
                AUTO_THREAD_RICH_TIMEOUT,
            ),
        )
        self.plain_send_timeout = max(
            1.0,
            _coerce_float(extra.get("plain_send_timeout_seconds"), PLAIN_SEND_TIMEOUT),
        )
        self.default_service = str(extra.get("default_service") or "auto").strip().lower()
        if self.default_service not in {"auto", "imessage", "sms"}:
            self.default_service = "auto"
        self.auto_launch_bridge = _coerce_bool(extra.get("auto_launch_bridge"), True)
        self._bridge_ready_until = 0.0
        self.default_reaction = str(extra.get("default_reaction") or "like").strip().lower()
        self.state_path = Path(
            os.path.expanduser(
                str(extra.get("state_path") or "~/.hermes/state/imsg-platform.json")
            )
        )
        self.allowed_group_ids = {
            str(item).strip()
            for item in str(extra.get("allowed_group_ids") or "").split(",")
            if str(item).strip()
        }
        self._proc: Optional[asyncio.subprocess.Process] = None
        self._reader_task: Optional[asyncio.Task] = None
        self._seen_rowids: set[str] = set()
        self._last_seen_rowid = self._load_last_seen_rowid()
        if self._last_seen_rowid is None:
            self._last_seen_rowid = self._current_max_rowid()
            if self._last_seen_rowid is not None:
                self._save_last_seen_rowid(self._last_seen_rowid)

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not self._acquire_platform_lock(PLATFORM_NAME, PLATFORM_NAME, "imsg adapter"):
            return False
        self._running = True
        self._reader_task = asyncio.create_task(self._watch_loop())
        logger.info("imsg platform connected using %s", self.cli_path)
        return True

    async def disconnect(self) -> None:
        self._running = False
        if self._reader_task:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            self._reader_task = None
        if self._proc:
            try:
                self._proc.terminate()
                await asyncio.wait_for(self._proc.wait(), timeout=5.0)
            except Exception:
                pass
            self._proc = None
        self._release_platform_lock()
        logger.info("imsg platform disconnected")

    async def _watch_loop(self) -> None:
        backoff = 2.0
        while self._running:
            cmd = self._build_watch_command()

            try:
                self._proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    limit=65536,
                )
                logger.info(
                    "imsg watch started pid=%s since_rowid=%s",
                    self._proc.pid,
                    self._last_seen_rowid,
                )
                backoff = 2.0
                if self._proc.stdout:
                    async for line in self._read_lines(self._proc.stdout):
                        if not self._running:
                            break
                        await self._handle_watch_line(line)
                rc = await self._proc.wait()
                if self._running:
                    logger.warning(
                        "imsg watch exited rc=%s, restarting in %.0fs",
                        rc,
                        backoff,
                    )
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60.0)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("imsg watch failed: %s", exc)
                if self._running:
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60.0)

    def _build_watch_command(self) -> list[str]:
        cmd = [
            self.cli_path,
            "watch",
            "--json",
            "--debounce",
            "250ms",
        ]
        if self.chat_id:
            cmd.extend(["--chat-id", self.chat_id])
        if self._last_seen_rowid is not None:
            cmd.extend(["--since-rowid", str(self._last_seen_rowid)])
        if self.enable_reactions:
            cmd.append("--reactions")
        if self.enable_attachments:
            cmd.append("--attachments")
        return cmd

    async def _read_lines(self, stream: asyncio.StreamReader):
        buffer = ""
        while True:
            chunk = await stream.read(4096)
            if not chunk:
                break
            buffer += chunk.decode("utf-8", errors="replace")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()
                if line:
                    yield line

    async def _handle_watch_line(self, line: str) -> None:
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            return

        message_rowid = str(msg.get("id") or "")
        rowid_int = self._coerce_rowid(message_rowid)
        if message_rowid:
            if message_rowid in self._seen_rowids:
                return
            self._seen_rowids.add(message_rowid)
            if len(self._seen_rowids) > 1000:
                self._seen_rowids = set(list(self._seen_rowids)[-750:])

        if msg.get("is_reaction"):
            try:
                await self._handle_reaction_event(msg)
            finally:
                self._advance_watch_cursor(rowid_int)
            return
        if msg.get("is_from_me") or msg.get("isFromMe"):
            self._advance_watch_cursor(rowid_int)
            return

        sender_handle = str(msg.get("sender") or "")
        sender_number = _normalize_phone(sender_handle) if "@" not in sender_handle else ""
        sender_name = str(msg.get("sender_name") or msg.get("senderName") or "")
        rowid = msg.get("chat_id")
        chat_identifier = str(msg.get("chat_identifier") or "")
        chat_guid = str(msg.get("chat_guid") or msg.get("chatGuid") or "")
        message_guid = str(
            msg.get("guid")
            or msg.get("message_guid")
            or msg.get("messageGuid")
            or ""
        )
        if message_rowid and message_guid:
            MESSAGE_GUID_BY_ROWID[message_rowid] = message_guid
        elif message_rowid:
            message_guid = self._message_guid_for_rowid(message_rowid)

        if rowid not in (None, ""):
            chat_id = str(rowid)
            if chat_identifier:
                try:
                    CHAT_ROWID_BY_IDENTIFIER[chat_identifier] = int(rowid)
                except (TypeError, ValueError):
                    pass
            if chat_guid and _is_chat_guid(chat_guid):
                CHAT_GUID_BY_ROWID[chat_id] = chat_guid
        else:
            chat_id = chat_identifier or sender_number or sender_handle

        is_group = bool(msg.get("is_group"))
        if is_group:
            rowid_str = str(rowid) if rowid not in (None, "") else ""
            if not self.allowed_group_ids or (
                rowid_str not in self.allowed_group_ids
                and chat_identifier not in self.allowed_group_ids
            ):
                logger.debug(
                    "dropping imsg group message from %s",
                    _redact(rowid_str or chat_identifier),
                )
                self._advance_watch_cursor(rowid_int)
                return

        text = str(msg.get("text") or "")
        attachments = msg.get("attachments") or []
        if not text and not attachments:
            self._advance_watch_cursor(rowid_int)
            return

        media_urls: list[str] = []
        media_types: list[str] = []
        if isinstance(attachments, list):
            for item in attachments:
                if not isinstance(item, dict):
                    continue
                path = item.get("path") or item.get("filename")
                if path:
                    media_urls.append(str(path))
                    media_types.append(
                        str(
                            item.get("mime_type")
                            or item.get("mimeType")
                            or "application/octet-stream"
                        )
                    )

        event = MessageEvent(
            text=text,
            message_type=MessageType.PHOTO if media_urls and not text else MessageType.TEXT,
            message_id=message_guid or message_rowid or None,
            media_urls=media_urls,
            media_types=media_types,
            reply_to_message_id=msg.get("reply_to_guid") or msg.get("replyToGUID") or None,
            reply_to_text=msg.get("replyToText") or None,
            source=self.build_source(
                chat_id=chat_id,
                chat_name=msg.get("chat_name") or sender_name or None,
                chat_type="group" if is_group else "dm",
                user_id=sender_number or sender_handle or None,
                user_name=sender_name or None,
                message_id=message_guid or message_rowid or None,
            ),
            raw_message=msg,
            timestamp=self._parse_timestamp(msg.get("created_at")),
        )
        logger.info(
            "imsg inbound message rowid=%s guid=%s chat_id=%s sender=%s text_len=%s attachments=%s",
            message_rowid or "?",
            message_guid or "?",
            _redact(chat_id),
            _redact(sender_handle or sender_name),
            len(text),
            len(media_urls),
        )
        await self._mark_read(chat_id)
        await self.handle_message(event)
        self._advance_watch_cursor(rowid_int)

    def _load_last_seen_rowid(self) -> Optional[int]:
        try:
            if not self.state_path.is_file():
                return None
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
            return self._coerce_rowid(payload.get("last_seen_rowid"))
        except Exception as exc:
            logger.debug("could not read imsg state from %s: %s", self.state_path, exc)
            return None

    def _save_last_seen_rowid(self, rowid: int) -> None:
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            self.state_path.write_text(
                json.dumps({"last_seen_rowid": rowid}, sort_keys=True) + "\n",
                encoding="utf-8",
            )
        except Exception as exc:
            logger.debug("could not write imsg state to %s: %s", self.state_path, exc)

    def _advance_watch_cursor(self, rowid: Optional[int]) -> None:
        if rowid is None:
            return
        if self._last_seen_rowid is not None and rowid <= self._last_seen_rowid:
            return
        self._last_seen_rowid = rowid
        self._save_last_seen_rowid(rowid)

    def _current_max_rowid(self) -> Optional[int]:
        try:
            db_path = Path(os.path.expanduser(self.db_path))
            if not db_path.is_file():
                return None
            uri = f"file:{db_path}?mode=ro"
            with sqlite3.connect(uri, uri=True, timeout=2.0) as conn:
                row = conn.execute("select max(rowid) from message").fetchone()
            return self._coerce_rowid(row[0] if row else None)
        except Exception as exc:
            logger.debug("could not read imsg message cursor from %s: %s", self.db_path, exc)
            return None

    def _coerce_rowid(self, value: Any) -> Optional[int]:
        try:
            rowid = int(str(value))
        except (TypeError, ValueError):
            return None
        return rowid if rowid > 0 else None

    async def _mark_read(self, chat_id: str) -> None:
        if not self.mark_read_enabled or not chat_id:
            return
        args = ["read", "--json"]
        if str(chat_id).isdigit():
            args.extend(["--chat-id", str(chat_id)])
        elif str(chat_id).startswith("iMessage;-;") or str(chat_id).startswith("any;-;"):
            args.extend(["--chat-identifier", str(chat_id)])
        else:
            args.extend(["--to", str(chat_id)])
        rc, _stdout, stderr = await _run_imsg(self.cli_path, args, timeout=5.0)
        if rc != 0:
            logger.debug("imsg read failed for %s: %s", _redact(chat_id), stderr[:200])

    async def _handle_reaction_event(self, msg: dict[str, Any]) -> None:
        handler = getattr(self, "handle_reaction", None)
        if not callable(handler):
            return
        result = handler(
            chat_id=str(msg.get("chat_id") or msg.get("chat_identifier") or ""),
            target_message_guid=str(msg.get("reacted_to_guid") or ""),
            reaction_type=str(msg.get("reaction_type") or ""),
            reaction_emoji=str(msg.get("reaction_emoji") or ""),
            is_add=bool(msg.get("is_reaction_add", True)),
            sender=str(msg.get("sender") or ""),
            raw=msg,
        )
        if asyncio.iscoroutine(result):
            await result

    def _parse_timestamp(self, value: Any) -> datetime:
        if isinstance(value, (int, float)):
            try:
                return datetime.fromtimestamp(value, tz=timezone.utc)
            except Exception:
                return datetime.now(tz=timezone.utc)
        if isinstance(value, str):
            try:
                if value.endswith("Z"):
                    value = value[:-1] + "+00:00"
                return datetime.fromisoformat(value)
            except Exception:
                return datetime.now(tz=timezone.utc)
        return datetime.now(tz=timezone.utc)

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        content = str(content or "")
        file_path = _metadata_get(metadata, "file", "file_path")
        if not content and not file_path:
            return SendResult(success=False, error="empty content")

        explicit_reply_to = _metadata_get(metadata, "reply_to", "reply_to_guid")
        rich_reply_to = explicit_reply_to
        if self.reply_threading == "never":
            rich_reply_to = None
        if (
            not rich_reply_to
            and reply_to
            and (
                self.reply_threading == "always"
                or _metadata_bool(metadata, False, "use_rich_reply")
            )
        ):
            rich_reply_to = reply_to

        rich_metadata_requested = _metadata_has_rich_send(
            metadata,
            include_reply=self.reply_threading != "never",
        )
        auto_threading_only = (
            bool(rich_reply_to)
            and not explicit_reply_to
            and not rich_metadata_requested
        )
        rich_requested = rich_metadata_requested or bool(rich_reply_to)
        if rich_requested:
            rich_result = await self.send_rich(
                chat_id=chat_id,
                text=content,
                file_path=file_path,
                effect=_metadata_get(metadata, "effect", "imsg_effect"),
                subject=_metadata_get(metadata, "subject"),
                reply_to=rich_reply_to,
                part=_metadata_get(metadata, "part"),
                format_ranges=_metadata_get(metadata, "format", "format_ranges"),
                no_dd_scan=_metadata_bool(metadata, False, "no_dd_scan"),
                timeout=self.auto_thread_timeout if auto_threading_only else 30.0,
                force_bridge_check=bool(rich_reply_to),
            )
            if not rich_result.success and rich_reply_to:
                logger.warning(
                    "imsg threaded rich send failed for %s; repairing bridge and retrying: %s",
                    _redact(chat_id),
                    rich_result.error or "unknown error",
                )
                self._bridge_ready_until = 0.0
                rich_result = await self.send_rich(
                    chat_id=chat_id,
                    text=content,
                    file_path=file_path,
                    effect=_metadata_get(metadata, "effect", "imsg_effect"),
                    subject=_metadata_get(metadata, "subject"),
                    reply_to=rich_reply_to,
                    part=_metadata_get(metadata, "part"),
                    format_ranges=_metadata_get(metadata, "format", "format_ranges"),
                    no_dd_scan=_metadata_bool(metadata, False, "no_dd_scan"),
                    timeout=self.auto_thread_timeout if auto_threading_only else 30.0,
                    force_bridge_check=True,
                )
            if rich_result.success:
                return rich_result
            if file_path or _metadata_bool(metadata, False, "require_rich", "force_rich"):
                return rich_result
            if not _metadata_bool(metadata, True, "fallback_to_plain"):
                return rich_result
            logger.warning(
                "imsg rich send failed for %s; falling back to plain send: %s",
                _redact(chat_id),
                rich_result.error or "unknown error",
            )
        return await self._send_plain(
            chat_id,
            content,
            try_bridge=not rich_requested,
        )

    async def _send_plain(
        self,
        chat_id: str,
        content: str,
        *,
        try_bridge: bool = True,
    ) -> SendResult:
        if not content:
            return SendResult(success=False, error="empty content")

        is_existing_chat = str(chat_id).isdigit() or str(chat_id).startswith(
            ("iMessage;-;", "any;-;")
        )
        if try_bridge and is_existing_chat:
            bridge_result = await self.send_rich(
                chat_id=chat_id,
                text=content,
                timeout=self.plain_send_timeout,
            )
            if bridge_result.success:
                return bridge_result
            logger.warning(
                "imsg bridge send failed for %s; falling back to AppleScript: %s",
                _redact(chat_id),
                bridge_result.error or "unknown error",
            )

        body = _render_markdown_for_imessage(content) if self.unicode_format else content
        if len(body) > MAX_MESSAGE_LENGTH:
            body = f"{body[: MAX_MESSAGE_LENGTH - 3]}..."

        # Direct addresses and bridge failures use imsg's bounded public
        # AppleScript transport. Set it explicitly rather than inheriting
        # imsg's runtime-dependent auto selection.
        params: dict[str, Any] = {"text": body, "transport": "applescript"}
        if str(chat_id).isdigit():
            params["chat_id"] = int(chat_id)
        elif str(chat_id).startswith("iMessage;-;") or str(chat_id).startswith("any;-;"):
            params["chat_identifier"] = str(chat_id)
        else:
            params["to"] = str(chat_id)
            params["service"] = self.default_service

        before_rowid = self._current_max_rowid()
        try:
            result = await self._rpc_call("send", params)
            message_id = str(result.get("id") or result.get("messageId") or "")
            if not message_id:
                message_id = self._latest_outbound_message_guid_after(chat_id, before_rowid)
            return SendResult(success=True, message_id=message_id, raw_response=result)
        except Exception as exc:
            logger.warning("imsg send failed: %s", exc)
            return SendResult(success=False, error=str(exc), retryable=True)

    async def send_file(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
    ) -> SendResult:
        path = Path(os.path.expanduser(str(file_path or "")))
        if not path.is_file():
            return SendResult(success=False, error=f"file not found: {file_path}")

        args = ["send", "--file", str(path), "--json"]
        if str(chat_id).isdigit():
            args.extend(["--chat-id", str(chat_id)])
        elif str(chat_id).startswith("iMessage;-;") or str(chat_id).startswith("any;-;"):
            args.extend(["--chat-identifier", str(chat_id)])
        else:
            args.extend(["--to", str(chat_id)])
        if caption:
            args.extend(["--text", caption])

        rc, stdout, stderr = await _run_imsg(self.cli_path, args, timeout=30.0)
        if rc != 0:
            return SendResult(success=False, error=f"imsg send --file exited {rc}: {stderr}")
        try:
            payload = json.loads(stdout) if stdout else {}
        except json.JSONDecodeError:
            payload = {"stdout": stdout}
        return SendResult(
            success=True,
            message_id=str(
                payload.get("id")
                or payload.get("messageId")
                or payload.get("status")
                or ""
            ),
            raw_response=payload,
        )

    async def send_image_file(
        self,
        chat_id: str,
        image_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        return await self.send_file(chat_id, image_path, caption)

    async def send_document(
        self,
        chat_id: str,
        document_path: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        return await self.send_file(chat_id, document_path, caption)

    async def send_typing(self, chat_id: str, metadata: Optional[dict[str, Any]] = None) -> None:
        if not self.send_typing_enabled or not chat_id:
            return
        args = ["typing", "--duration", "8s"]
        if str(chat_id).isdigit():
            args.extend(["--chat-id", str(chat_id)])
        else:
            args.extend(["--to", str(chat_id)])
        rc, _stdout, stderr = await _run_imsg(self.cli_path, args, timeout=3.0)
        if rc not in (0, -1):
            logger.debug("imsg typing failed: %s", stderr[:200])

    async def react(self, chat_id: str, message_id: str, reaction: str) -> SendResult:
        reaction = str(reaction or "").strip().lower()
        if not str(chat_id).isdigit():
            return SendResult(success=False, error="imsg react requires a numeric chat_id")
        if not reaction:
            reaction = self.default_reaction
        args = ["react", "--chat-id", str(chat_id), "--reaction", reaction, "--json"]
        rc, stdout, stderr = await _run_imsg(self.cli_path, args, timeout=10.0)
        if rc != 0:
            if "osascript is not allowed" in stderr:
                stderr = (
                    "imsg react needs Accessibility permission for the Hermes "
                    "Python process in System Settings."
                )
            return SendResult(success=False, error=f"imsg react exited {rc}: {stderr}")
        try:
            payload = json.loads(stdout) if stdout else {}
        except json.JSONDecodeError:
            payload = {"stdout": stdout}
        return SendResult(success=True, message_id=message_id or "", raw_response=payload)

    async def _rpc_call(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout: Optional[float] = None,
    ) -> dict[str, Any]:
        timeout = self.plain_send_timeout if timeout is None else timeout
        request = {
            "jsonrpc": "2.0",
            "id": f"h{os.urandom(4).hex()}",
            "method": method,
            "params": params,
        }
        proc = await asyncio.create_subprocess_exec(
            self.cli_path,
            "rpc",
            "--json",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=65536,
            start_new_session=True,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(input=json.dumps(request).encode("utf-8")),
                timeout=timeout,
            )
        except asyncio.TimeoutError as exc:
            await _kill_process_group(proc)
            raise RuntimeError(f"imsg rpc timed out after {timeout:.0f}s") from exc
        if proc.returncode != 0:
            raise RuntimeError(
                f"imsg rpc exited {proc.returncode}: "
                f"{stderr.decode(errors='replace').strip()}"
            )
        try:
            response = json.loads(stdout.decode("utf-8", errors="replace"))
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"invalid imsg rpc response: {exc}") from exc
        if response.get("error"):
            raise RuntimeError(f"imsg rpc error: {response['error']}")
        result = response.get("result") or {}
        return result if isinstance(result, dict) else {"result": result}

    async def _run_json_command(
        self,
        args: list[str],
        *,
        timeout: float = 15.0,
    ) -> tuple[bool, dict[str, Any], str]:
        rc, stdout, stderr = await _run_imsg(self.cli_path, args, timeout=timeout)
        if rc != 0:
            details = stderr or stdout or "no output"
            return False, {}, f"imsg {' '.join(args[:2])} exited {rc}: {details}"
        if not stdout:
            return True, {}, ""
        try:
            payload = json.loads(stdout)
        except json.JSONDecodeError:
            return True, {"stdout": stdout}, ""
        if isinstance(payload, dict):
            return True, payload, ""
        return True, {"result": payload}, ""

    async def _run_send_command(
        self,
        args: list[str],
        *,
        timeout: float = 15.0,
    ) -> SendResult:
        ok, payload, error = await self._run_json_command(args, timeout=timeout)
        if not ok:
            return SendResult(success=False, error=error, retryable=True)
        return SendResult(
            success=True,
            message_id=_message_id_from_payload(payload),
            raw_response=payload,
        )

    async def _run_action_command(
        self,
        args: list[str],
        *,
        timeout: float = 15.0,
    ) -> dict[str, Any]:
        ok, payload, error = await self._run_json_command(args, timeout=timeout)
        if not ok:
            return {"success": False, "error": error}
        return {"success": True, "result": payload}

    def _chat_value(self, chat_id: str) -> str:
        value = str(chat_id or "").strip()
        if not value or not value.isdigit():
            return value
        return self._chat_guid_for_rowid(value) or value

    def _chat_guid_for_rowid(self, rowid: str) -> str:
        cached = CHAT_GUID_BY_ROWID.get(str(rowid))
        if cached:
            return cached
        try:
            db_path = Path(os.path.expanduser(self.db_path))
            if not db_path.is_file():
                return ""
            uri = f"file:{db_path}?mode=ro"
            with sqlite3.connect(uri, uri=True, timeout=2.0) as conn:
                row = conn.execute(
                    "select guid from chat where rowid = ?",
                    (int(rowid),),
                ).fetchone()
            guid = str(row[0] or "") if row else ""
            if guid:
                CHAT_GUID_BY_ROWID[str(rowid)] = guid
            return guid
        except Exception as exc:
            logger.debug("could not resolve imsg chat rowid %s to guid: %s", rowid, exc)
            return ""

    def _message_guid_for_rowid(self, rowid: str) -> str:
        cached = MESSAGE_GUID_BY_ROWID.get(str(rowid))
        if cached:
            return cached
        try:
            db_path = Path(os.path.expanduser(self.db_path))
            if not db_path.is_file():
                return ""
            uri = f"file:{db_path}?mode=ro"
            with sqlite3.connect(uri, uri=True, timeout=2.0) as conn:
                row = conn.execute(
                    "select guid from message where rowid = ?",
                    (int(rowid),),
                ).fetchone()
            guid = str(row[0] or "") if row else ""
            if guid:
                MESSAGE_GUID_BY_ROWID[str(rowid)] = guid
            return guid
        except Exception as exc:
            logger.debug("could not resolve imsg message rowid %s to guid: %s", rowid, exc)
            return ""

    def _chat_rowid_for_chat_id(self, chat_id: str) -> Optional[int]:
        value = str(chat_id or "").strip()
        if not value:
            return None
        if value.isdigit():
            return int(value)
        cached = CHAT_ROWID_BY_IDENTIFIER.get(value)
        if cached:
            return cached
        try:
            db_path = Path(os.path.expanduser(self.db_path))
            if not db_path.is_file():
                return None
            identifiers = [value]
            if value.startswith("iMessage;-;") or value.startswith("any;-;"):
                query = "select rowid from chat where guid = ? limit 1"
                params: tuple[Any, ...] = (value,)
            else:
                normalized = _normalize_phone(value) if "@" not in value else value
                if normalized and normalized != value:
                    identifiers.append(normalized)
                query = (
                    "select rowid from chat where chat_identifier in "
                    f"({','.join('?' for _ in identifiers)}) "
                    "order by rowid desc limit 1"
                )
                params = tuple(identifiers)
            uri = f"file:{db_path}?mode=ro"
            with sqlite3.connect(uri, uri=True, timeout=2.0) as conn:
                row = conn.execute(query, params).fetchone()
            rowid = self._coerce_rowid(row[0] if row else None)
            if rowid:
                CHAT_ROWID_BY_IDENTIFIER[value] = rowid
            return rowid
        except Exception as exc:
            logger.debug("could not resolve imsg chat id %s to rowid: %s", _redact(value), exc)
            return None

    def _latest_outbound_message_guid_after(self, chat_id: str, after_rowid: Optional[int]) -> str:
        chat_rowid = self._chat_rowid_for_chat_id(chat_id)
        if not chat_rowid:
            return ""
        try:
            db_path = Path(os.path.expanduser(self.db_path))
            if not db_path.is_file():
                return ""
            uri = f"file:{db_path}?mode=ro"
            with sqlite3.connect(uri, uri=True, timeout=2.0) as conn:
                row = conn.execute(
                    """
                    select m.rowid, m.guid
                    from message m
                    join chat_message_join cmj on cmj.message_id = m.rowid
                    where cmj.chat_id = ?
                      and m.is_from_me = 1
                      and m.rowid > ?
                    order by m.rowid desc
                    limit 1
                    """,
                    (chat_rowid, int(after_rowid or 0)),
                ).fetchone()
            if not row:
                return ""
            rowid = str(row[0])
            guid = str(row[1] or "")
            if guid:
                MESSAGE_GUID_BY_ROWID[rowid] = guid
            return guid
        except Exception as exc:
            logger.debug("could not resolve latest outbound imsg message for %s: %s", _redact(chat_id), exc)
            return ""

    async def get_capabilities(self) -> dict[str, Any]:
        return await self._run_action_command(["status", "--json"], timeout=5.0)

    def _bridge_is_ready(self, payload: dict[str, Any]) -> bool:
        if payload.get("v2_ready") is True:
            return True
        try:
            return int(payload.get("bridge_version") or 0) >= 2
        except (TypeError, ValueError):
            return False

    async def _ensure_bridge_ready(self, *, force: bool = False) -> tuple[bool, str]:
        if not self.auto_launch_bridge:
            return True, ""
        if not force and time.monotonic() < self._bridge_ready_until:
            return True, ""

        ok, payload, error = await self._run_json_command(
            ["status", "--json"],
            timeout=BRIDGE_STATUS_TIMEOUT,
        )
        if ok and self._bridge_is_ready(payload):
            self._bridge_ready_until = time.monotonic() + BRIDGE_READY_TTL
            return True, ""

        logger.warning(
            "imsg bridge not ready for rich send; launching Messages bridge: %s",
            error or payload or "not ready",
        )
        ok, payload, error = await self._launch_bridge()
        if not ok:
            return False, error
        ready, ready_error = await self._wait_for_bridge_ready()
        if ready:
            return True, ""

        logger.warning(
            "imsg bridge still not ready after launch; forcing Messages relaunch: %s",
            ready_error or payload or "not ready",
        )
        ok, payload, error = await self._force_relaunch_bridge()
        if not ok:
            return False, error
        ready, ready_error = await self._wait_for_bridge_ready()
        if ready:
            return True, ""

        return False, ready_error or f"imsg bridge not ready after relaunch: {payload}"

    async def _launch_bridge(self) -> tuple[bool, dict[str, Any], str]:
        ok, payload, error = await self._run_json_command(
            ["launch", "--json"],
            timeout=BRIDGE_LAUNCH_TIMEOUT,
        )
        if not ok:
            return False, payload, error or "imsg bridge launch failed"
        return True, payload, ""

    async def _force_relaunch_bridge(self) -> tuple[bool, dict[str, Any], str]:
        ok, payload, error = await self._run_json_command(
            ["launch", "--kill-only", "--json"],
            timeout=BRIDGE_LAUNCH_TIMEOUT,
        )
        if not ok:
            return False, payload, error or "imsg bridge kill failed"
        await asyncio.sleep(1.0)
        return await self._launch_bridge()

    async def _wait_for_bridge_ready(self) -> tuple[bool, str]:
        last_payload: dict[str, Any] = {}
        last_error = ""
        for delay in (0.5, 1.0, 2.0):
            await asyncio.sleep(delay)
            ok, payload, error = await self._run_json_command(
                ["status", "--json"],
                timeout=BRIDGE_STATUS_TIMEOUT,
            )
            if ok and self._bridge_is_ready(payload):
                self._bridge_ready_until = time.monotonic() + BRIDGE_READY_TTL
                return True, ""
            last_payload = payload
            last_error = error
        return False, last_error or f"imsg bridge not ready: {last_payload}"

    async def send_rich(
        self,
        chat_id: str,
        text: str = "",
        *,
        file_path: Optional[str] = None,
        effect: Optional[str] = None,
        subject: Optional[str] = None,
        reply_to: Optional[str] = None,
        part: Any = None,
        format_ranges: Any = None,
        no_dd_scan: bool = False,
        timeout: float = 30.0,
        force_bridge_check: bool = False,
    ) -> SendResult:
        if not text and not file_path:
            return SendResult(success=False, error="send_rich requires text or file_path")
        bridge_ready, bridge_error = await self._ensure_bridge_ready(
            force=force_bridge_check
        )
        if not bridge_ready:
            return SendResult(success=False, error=bridge_error, retryable=True)
        args = ["send-rich", "--chat", self._chat_value(chat_id), "--json"]
        if text:
            body = _render_markdown_for_imessage(text) if self.unicode_format else text
            args.extend(["--text", body[:MAX_MESSAGE_LENGTH]])
        if file_path:
            args.extend(["--file", os.path.expanduser(str(file_path))])
        if effect:
            args.extend(["--effect", str(effect)])
        if subject:
            args.extend(["--subject", str(subject)])
        if reply_to:
            args.extend(["--reply-to", str(reply_to)])
        if part is not None:
            args.extend(["--part", str(part)])
        if format_ranges is not None:
            formatted = (
                json.dumps(format_ranges)
                if isinstance(format_ranges, (list, dict))
                else str(format_ranges)
            )
            args.extend(["--format", formatted])
        if no_dd_scan:
            args.append("--no-dd-scan")
        return await self._run_send_command(args, timeout=timeout)

    async def send_multipart(
        self,
        chat_id: str,
        parts: list[dict[str, Any]],
        *,
        effect: Optional[str] = None,
        subject: Optional[str] = None,
    ) -> SendResult:
        if not parts:
            return SendResult(success=False, error="send_multipart requires at least one part")
        args = [
            "send-multipart",
            "--chat",
            self._chat_value(chat_id),
            "--parts",
            json.dumps(parts),
            "--json",
        ]
        if effect:
            args.extend(["--effect", str(effect)])
        if subject:
            args.extend(["--subject", str(subject)])
        return await self._run_send_command(args, timeout=30.0)

    async def send_attachment(
        self,
        chat_id: str,
        file_path: str,
        *,
        reply_to: Optional[str] = None,
        transport: Optional[str] = None,
        audio: bool = False,
    ) -> SendResult:
        path = Path(os.path.expanduser(str(file_path or "")))
        if not path.is_file():
            return SendResult(success=False, error=f"file not found: {file_path}")
        args = [
            "send-attachment",
            "--chat",
            self._chat_value(chat_id),
            "--file",
            str(path),
            "--json",
        ]
        if reply_to:
            args.extend(["--reply-to", str(reply_to)])
        if transport:
            args.extend(["--transport", str(transport)])
        if audio:
            args.append("--audio")
        return await self._run_send_command(args, timeout=30.0)

    async def send_poll(
        self,
        chat_id: str,
        question: str,
        options: list[str],
        *,
        reply_to: Optional[str] = None,
    ) -> SendResult:
        clean_options = [str(item).strip() for item in options if str(item).strip()]
        if not question or len(clean_options) < 2:
            return SendResult(success=False, error="send_poll requires a question and at least two options")
        args = [
            "poll",
            "send",
            "--chat",
            self._chat_value(chat_id),
            "--question",
            str(question),
            "--json",
        ]
        if reply_to:
            args.extend(["--reply-to", str(reply_to)])
        for option in clean_options:
            args.extend(["--option", option])
        return await self._run_send_command(args, timeout=30.0)

    async def tapback(
        self,
        chat_id: str,
        message_id: str,
        kind: str,
        *,
        part: Any = None,
        remove: bool = False,
    ) -> SendResult:
        if not message_id:
            return SendResult(success=False, error="tapback requires message_id")
        normalized = _TAPBACK_ALIASES.get(str(kind or "").strip().lower(), str(kind or "").strip().lower())
        if not normalized:
            normalized = _TAPBACK_ALIASES.get(self.default_reaction, self.default_reaction)
        args = [
            "tapback",
            "--chat",
            self._chat_value(chat_id),
            "--message",
            str(message_id),
            "--kind",
            normalized,
            "--json",
        ]
        if part is not None:
            args.extend(["--part", str(part)])
        if remove:
            args.append("--remove")
        result = await self._run_send_command(args, timeout=10.0)
        if result.success and not result.message_id:
            result.message_id = str(message_id)
        return result

    async def add_reaction(
        self,
        chat_id: str,
        emoji: str,
        message_id: Optional[str] = None,
    ) -> dict[str, Any]:
        if message_id:
            result = await self.tapback(chat_id, message_id, emoji)
        else:
            result = await self.react(chat_id, "", emoji)
        if result.success:
            return {"success": True, "message_id": result.message_id, "raw": result.raw_response}
        return {"success": False, "error": result.error}

    async def remove_reaction(
        self,
        chat_id: str,
        message_id: Optional[str] = None,
        emoji: Optional[str] = None,
    ) -> dict[str, Any]:
        if not message_id:
            return {"success": False, "error": "remove_reaction requires message_id"}
        result = await self.tapback(chat_id, message_id, emoji or self.default_reaction, remove=True)
        if result.success:
            return {"success": True, "message_id": result.message_id, "raw": result.raw_response}
        return {"success": False, "error": result.error}

    async def edit_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
        *,
        finalize: bool = False,
    ) -> SendResult:
        if not message_id:
            return SendResult(success=False, error="edit_message requires message_id")
        args = [
            "edit",
            "--chat",
            self._chat_value(chat_id),
            "--message",
            str(message_id),
            "--new-text",
            str(content or ""),
            "--json",
        ]
        return await self._run_send_command(args, timeout=20.0)

    async def edit_imsg_message(
        self,
        chat_id: str,
        message_id: str,
        content: str,
    ) -> SendResult:
        return await self.edit_message(chat_id, message_id, content)

    async def unsend_message(
        self,
        chat_id: str,
        message_id: str,
        *,
        part: Any = None,
    ) -> SendResult:
        if not message_id:
            return SendResult(success=False, error="unsend_message requires message_id")
        args = ["unsend", "--chat", self._chat_value(chat_id), "--message", str(message_id), "--json"]
        if part is not None:
            args.extend(["--part", str(part)])
        return await self._run_send_command(args, timeout=20.0)

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        if not message_id:
            return False
        result = await self._run_send_command(
            [
                "delete-message",
                "--chat",
                self._chat_value(chat_id),
                "--message",
                str(message_id),
                "--json",
            ],
            timeout=20.0,
        )
        return result.success

    async def notify_anyways(self, chat_id: str, message_id: str) -> SendResult:
        if not message_id:
            return SendResult(success=False, error="notify_anyways requires message_id")
        return await self._run_send_command(
            [
                "notify-anyways",
                "--chat",
                self._chat_value(chat_id),
                "--message",
                str(message_id),
                "--json",
            ],
            timeout=15.0,
        )

    async def list_chats(self, *, limit: int = 50) -> dict[str, Any]:
        return await self._run_action_command(["chats", "--limit", str(limit), "--json"])

    async def group_info(self, chat_id: str) -> dict[str, Any]:
        return await self._run_action_command(["group", "--chat-id", str(chat_id), "--json"])

    async def history(
        self,
        chat_id: str,
        *,
        limit: int = 50,
        participants: Optional[str] = None,
        start: Optional[str] = None,
        end: Optional[str] = None,
        attachments: bool = True,
        convert_attachments: bool = False,
    ) -> dict[str, Any]:
        args = ["history", "--chat-id", str(chat_id), "--limit", str(limit), "--json"]
        if participants:
            args.extend(["--participants", str(participants)])
        if start:
            args.extend(["--start", str(start)])
        if end:
            args.extend(["--end", str(end)])
        if attachments:
            args.append("--attachments")
        if convert_attachments:
            args.append("--convert-attachments")
        return await self._run_action_command(args, timeout=20.0)

    async def create_chat(
        self,
        addresses: list[str],
        *,
        name: Optional[str] = None,
        text: Optional[str] = None,
    ) -> dict[str, Any]:
        clean_addresses = [str(item).strip() for item in addresses if str(item).strip()]
        if not clean_addresses:
            return {"success": False, "error": "create_chat requires at least one address"}
        args = ["chat-create", "--addresses", ",".join(clean_addresses), "--json"]
        if name:
            args.extend(["--name", str(name)])
        if text:
            args.extend(["--text", str(text)])
        return await self._run_action_command(args, timeout=30.0)

    async def set_chat_name(self, chat_id: str, name: str) -> dict[str, Any]:
        return await self._run_action_command(
            ["chat-name", "--chat", self._chat_value(chat_id), "--name", str(name), "--json"],
            timeout=20.0,
        )

    async def set_chat_photo(self, chat_id: str, file_path: Optional[str] = None) -> dict[str, Any]:
        args = ["chat-photo", "--chat", self._chat_value(chat_id), "--json"]
        if file_path:
            args.extend(["--file", os.path.expanduser(str(file_path))])
        return await self._run_action_command(args, timeout=30.0)

    async def add_chat_member(self, chat_id: str, address: str) -> dict[str, Any]:
        return await self._run_action_command(
            ["chat-add-member", "--chat", self._chat_value(chat_id), "--address", str(address), "--json"],
            timeout=20.0,
        )

    async def remove_chat_member(self, chat_id: str, address: str) -> dict[str, Any]:
        return await self._run_action_command(
            ["chat-remove-member", "--chat", self._chat_value(chat_id), "--address", str(address), "--json"],
            timeout=20.0,
        )

    async def leave_chat(self, chat_id: str) -> dict[str, Any]:
        return await self._run_action_command(
            ["chat-leave", "--chat", self._chat_value(chat_id), "--json"],
            timeout=20.0,
        )

    async def delete_chat(self, chat_id: str) -> dict[str, Any]:
        return await self._run_action_command(
            ["chat-delete", "--chat", self._chat_value(chat_id), "--json"],
            timeout=20.0,
        )

    async def mark_chat(self, chat_id: str, *, read: bool = True) -> dict[str, Any]:
        return await self._run_action_command(
            ["chat-mark", "--chat", self._chat_value(chat_id), "--read" if read else "--unread", "--json"],
            timeout=10.0,
        )

    async def search(
        self,
        query: str,
        *,
        match: str = "contains",
        limit: int = 50,
    ) -> dict[str, Any]:
        if not query:
            return {"success": False, "error": "search requires query"}
        return await self._run_action_command(
            ["search", "--query", str(query), "--match", str(match), "--limit", str(limit), "--json"],
            timeout=20.0,
        )

    async def account(self, *, local: bool = False) -> dict[str, Any]:
        args = ["account", "--json"]
        if local:
            args.append("--local")
        return await self._run_action_command(args, timeout=10.0)

    async def whois(
        self,
        address: str,
        *,
        address_type: Optional[str] = None,
        local: bool = False,
    ) -> dict[str, Any]:
        if not address:
            return {"success": False, "error": "whois requires address"}
        args = ["whois", "--address", str(address), "--json"]
        if address_type:
            args.extend(["--type", str(address_type)])
        if local:
            args.append("--local")
        return await self._run_action_command(args, timeout=15.0)

    async def nickname(self, address: str, *, local: bool = False) -> dict[str, Any]:
        if not address:
            return {"success": False, "error": "nickname requires address"}
        args = ["nickname", "--address", str(address), "--json"]
        if local:
            args.append("--local")
        return await self._run_action_command(args, timeout=15.0)

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        rc, stdout, _stderr = await _run_imsg(
            self.cli_path,
            ["chats", "--json", "--limit", "100"],
            timeout=10.0,
        )
        if rc != 0:
            return {"name": chat_id, "type": "dm", "chat_id": chat_id}
        try:
            chats = json.loads(stdout)
        except json.JSONDecodeError:
            chats = []
        if isinstance(chats, list):
            for chat in chats:
                if not isinstance(chat, dict):
                    continue
                identifiers = {
                    str(chat.get("id") or ""),
                    str(chat.get("chat_id") or ""),
                    str(chat.get("identifier") or ""),
                    str(chat.get("chat_identifier") or ""),
                }
                if str(chat_id) in identifiers:
                    return {
                        "name": chat.get("display_name") or chat.get("contact_name") or chat_id,
                        "type": "group" if chat.get("is_group") else "dm",
                        "chat_id": chat_id,
                    }
        return {"name": chat_id, "type": "dm", "chat_id": chat_id}


async def _standalone_send(
    pconfig: PlatformConfig,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[list[str]] = None,
    force_document: bool = False,
) -> dict:
    adapter = ImsgAdapter(pconfig)
    if message:
        result = await adapter.send(chat_id, message)
        if not result.success:
            return {"error": result.error or "send failed"}
    last_id = ""
    for media_path in media_files or []:
        result = await adapter.send_file(chat_id, media_path)
        if not result.success:
            return {"error": result.error or "media send failed"}
        last_id = result.message_id or last_id
    return {"success": True, "message_id": last_id}


def register(ctx) -> None:
    ctx.register_platform(
        name=PLATFORM_NAME,
        label="iMessage via imsg",
        adapter_factory=lambda cfg: ImsgAdapter(cfg),
        check_fn=check_imsg_requirements,
        is_connected=_is_connected,
        required_env=["IMSG_ENABLED"],
        install_hint="Install imsg with: brew install steipete/tap/imsg",
        env_enablement_fn=_env_enablement,
        apply_yaml_config_fn=_apply_yaml_config,
        cron_deliver_env_var="IMSG_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        allowed_users_env="IMSG_ALLOWED_USERS",
        allow_all_env="IMSG_ALLOW_ALL_USERS",
        max_message_length=MAX_MESSAGE_LENGTH,
        emoji="iM",
        pii_safe=True,
        platform_hint=(
            "You are communicating through iMessage on the user's Mac via imsg. "
            "Keep replies concise and text-message friendly. Formatting support "
            "is limited, so prefer plain text and short lists."
        ),
    )
