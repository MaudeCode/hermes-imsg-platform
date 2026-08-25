"""Tests for the Hermes imsg platform plugin."""

from __future__ import annotations

import asyncio
import inspect
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import uuid
from unittest.mock import AsyncMock

from gateway.config import Platform, PlatformConfig
from gateway.platform_registry import PlatformEntry, platform_registry

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_NAME = "hermes_imsg_platform_test"
if PACKAGE_NAME not in sys.modules:
    spec = importlib.util.spec_from_file_location(
        PACKAGE_NAME,
        PLUGIN_ROOT / "__init__.py",
        submodule_search_locations=[str(PLUGIN_ROOT)],
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[PACKAGE_NAME] = module
    assert spec and spec.loader
    spec.loader.exec_module(module)

imsg_adapter_module = importlib.import_module(f"{PACKAGE_NAME}.adapter")
imsg_tools_module = importlib.import_module(f"{PACKAGE_NAME}.imsg_tools")
from hermes_imsg_platform_test.adapter import (
    CHAT_GUID_BY_ROWID,
    CHAT_ROWID_BY_IDENTIFIER,
    ImsgAdapter,
    MESSAGE_GUID_BY_ROWID,
    _apply_yaml_config,
    _env_enablement,
    _normalize_phone,
    _normalize_reply_threading,
    _redact,
    register,
)

if not platform_registry.is_registered("imsg"):
    platform_registry.register(
        PlatformEntry(
            name="imsg",
            label="iMessage via imsg",
            adapter_factory=lambda cfg: ImsgAdapter(cfg),
            check_fn=lambda: True,
        )
    )


def _make_config(**extra):
    extra.setdefault("db_path", "/tmp/hermes-imsg-test-missing-chat.db")
    extra.setdefault(
        "state_path",
        os.path.join(
            tempfile.gettempdir(),
            f"hermes-imsg-test-state-{os.getpid()}-{uuid.uuid4().hex}.json",
        ),
    )
    extra.setdefault("mark_read", False)
    extra.setdefault("auto_launch_bridge", False)
    return PlatformConfig(enabled=True, extra=extra)


def _make_line(**overrides) -> str:
    payload = {
        "id": 778,
        "guid": "MESSAGE-GUID-778",
        "chat_id": 4,
        "chat_identifier": "+15555550100",
        "chat_name": "",
        "created_at": "2026-06-18T21:39:28.766Z",
        "sender": "+15555550100",
        "sender_name": "Example User",
        "is_from_me": False,
        "is_group": False,
        "text": "hello",
        "attachments": [],
    }
    payload.update(overrides)
    return json.dumps(payload)


def test_connect_accepts_gateway_reconnect_kwarg():
    signature = inspect.signature(ImsgAdapter.connect)
    assert "is_reconnect" in signature.parameters


def test_helpers_redact_and_normalize_phone():
    assert _normalize_phone("(555) 555-0100") == "+5555550100"
    assert (
        _redact("call +15555550100 or person@example.com")
        == "call [REDACTED] or [REDACTED]"
    )


def test_normalize_reply_threading_modes():
    assert _normalize_reply_threading("explicit") == "explicit"
    assert _normalize_reply_threading("always") == "always"
    assert _normalize_reply_threading("never") == "never"
    assert _normalize_reply_threading("threaded") == "always"
    assert _normalize_reply_threading("off") == "never"
    assert _normalize_reply_threading(None, legacy_rich_replies=True) == "always"
    assert _normalize_reply_threading(None, legacy_rich_replies=False) == "explicit"
    assert _normalize_reply_threading("bogus") == "explicit"


def test_env_enablement_requires_enabled(monkeypatch):
    monkeypatch.delenv("IMSG_ENABLED", raising=False)
    assert _env_enablement() is None

    monkeypatch.setenv("IMSG_ENABLED", "true")
    monkeypatch.setenv("IMSG_CHAT_ID", "4")

    assert _env_enablement() == {"enabled": True, "chat_id": "4"}


def test_apply_yaml_config_bridges_auth_env(monkeypatch):
    monkeypatch.delenv("IMSG_ALLOWED_USERS", raising=False)
    monkeypatch.delenv("IMSG_ALLOW_ALL_USERS", raising=False)
    platform_cfg = {}

    extra = _apply_yaml_config(
        {
            "imsg": {
                "enabled": True,
                "cli_path": "/opt/homebrew/bin/imsg",
                "allowed_users": ["+15555550100", "person@example.com"],
                "allow_all_users": False,
            }
        },
        platform_cfg,
    )

    assert extra == {"cli_path": "/opt/homebrew/bin/imsg", "enabled": True}
    assert platform_cfg["enabled"] is True
    assert os.environ["IMSG_ALLOWED_USERS"] == "+15555550100,person@example.com"
    assert os.environ["IMSG_ALLOW_ALL_USERS"] == "false"


def test_apply_yaml_config_preserves_structured_home_channel(monkeypatch):
    monkeypatch.delenv("IMSG_HOME_CHANNEL", raising=False)
    platform_cfg = {}

    extra = _apply_yaml_config(
        {
            "imsg": {
                "enabled": True,
                "home_channel": {
                    "platform": "imsg",
                    "chat_id": "1",
                    "name": "Example iMessage",
                },
            }
        },
        platform_cfg,
    )

    assert extra == {
        "enabled": True,
        "home_channel": {
            "platform": "imsg",
            "chat_id": "1",
            "name": "Example iMessage",
        },
    }
    assert "IMSG_HOME_CHANNEL" not in os.environ


def test_apply_yaml_config_copies_reply_threading():
    platform_cfg = {}

    extra = _apply_yaml_config(
        {
            "imsg": {
                "enabled": True,
                "auto_launch_bridge": True,
                "default_service": "auto",
                "reply_threading": "always",
                "reply_threading_timeout_seconds": 8,
                "plain_send_timeout_seconds": 20,
            }
        },
        platform_cfg,
    )

    assert extra == {
        "enabled": True,
        "auto_launch_bridge": True,
        "default_service": "auto",
        "reply_threading": "always",
        "reply_threading_timeout_seconds": 8,
        "plain_send_timeout_seconds": 20,
    }


def test_handle_watch_line_emits_message_event():
    adapter = ImsgAdapter(_make_config())
    adapter.handle_message = AsyncMock()
    CHAT_GUID_BY_ROWID.clear()
    MESSAGE_GUID_BY_ROWID.clear()

    asyncio.run(
        adapter._handle_watch_line(
            _make_line(chat_guid="iMessage;-;+15555550100")
        )
    )

    adapter.handle_message.assert_awaited_once()
    event = adapter.handle_message.await_args.args[0]
    assert event.text == "hello"
    assert event.message_id == "MESSAGE-GUID-778"
    assert event.source.message_id == "MESSAGE-GUID-778"
    assert event.source.platform == Platform("imsg")
    assert event.source.chat_id == "4"
    assert event.source.chat_type == "dm"
    assert event.source.user_id == "+15555550100"
    assert CHAT_ROWID_BY_IDENTIFIER["+15555550100"] == 4
    assert CHAT_GUID_BY_ROWID["4"] == "iMessage;-;+15555550100"
    assert MESSAGE_GUID_BY_ROWID["778"] == "MESSAGE-GUID-778"


def test_watch_command_uses_persisted_cursor(tmp_path):
    state_path = tmp_path / "imsg-platform.json"
    state_path.write_text('{"last_seen_rowid": 4200}\n', encoding="utf-8")
    adapter = ImsgAdapter(
        _make_config(state_path=str(state_path), db_path=str(tmp_path / "missing.db"))
    )

    cmd = adapter._build_watch_command()

    assert "--since-rowid" in cmd
    assert cmd[cmd.index("--since-rowid") + 1] == "4200"


def test_handle_watch_line_marks_read_and_advances_cursor(tmp_path):
    state_path = tmp_path / "imsg-platform.json"
    adapter = ImsgAdapter(
        _make_config(
            mark_read=True,
            state_path=str(state_path),
            db_path=str(tmp_path / "missing.db"),
        )
    )
    adapter.handle_message = AsyncMock()
    adapter._mark_read = AsyncMock()

    asyncio.run(adapter._handle_watch_line(_make_line(id=4201, chat_id=4)))

    adapter._mark_read.assert_awaited_once_with("4")
    assert json.loads(state_path.read_text(encoding="utf-8")) == {
        "last_seen_rowid": 4201
    }


def test_handle_watch_line_drops_self_and_unallowed_groups():
    adapter = ImsgAdapter(_make_config())
    adapter.handle_message = AsyncMock()

    asyncio.run(adapter._handle_watch_line(_make_line(is_from_me=True)))
    asyncio.run(
        adapter._handle_watch_line(_make_line(id=779, is_group=True, chat_id=9))
    )

    adapter.handle_message.assert_not_called()


def test_handle_watch_line_allows_configured_group():
    adapter = ImsgAdapter(_make_config(allowed_group_ids="9"))
    adapter.handle_message = AsyncMock()

    asyncio.run(
        adapter._handle_watch_line(_make_line(is_group=True, chat_id=9, id=779))
    )

    adapter.handle_message.assert_awaited_once()
    event = adapter.handle_message.await_args.args[0]
    assert event.source.chat_type == "group"
    assert event.source.chat_id == "9"


def test_plain_send_uses_bridge_for_existing_chat(monkeypatch):
    CHAT_GUID_BY_ROWID.clear()
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["args"] = args
        captured["timeout"] = timeout
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(adapter.send("4", "hello"))

    assert result.success is True
    assert result.message_id == "message-1"
    assert captured["args"] == [
        "send-rich",
        "--chat",
        "4",
        "--json",
        "--text",
        "hello",
    ]
    assert captured["timeout"] == 20.0


def test_plain_bridge_failure_falls_back_to_applescript(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    calls = []

    async def fake_send_rich(*_args, **_kwargs):
        calls.append("bridge")
        return imsg_adapter_module.SendResult(success=False, error="bridge unavailable")

    async def fake_rpc(method, params):
        calls.append((method, params))
        return {"id": "message-1"}

    monkeypatch.setattr(adapter, "send_rich", fake_send_rich)
    monkeypatch.setattr(adapter, "_rpc_call", fake_rpc)

    result = asyncio.run(adapter.send("4", "hello"))

    assert result.success is True
    assert calls == [
        "bridge",
        (
            "send",
            {"text": "hello", "transport": "applescript", "chat_id": 4},
        ),
    ]


def test_send_reply_uses_plain_path_by_default(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    captured = {}

    async def fake_send_rich(*_args, **kwargs):
        captured.update(kwargs)
        return imsg_adapter_module.SendResult(success=True, message_id="message-1")

    monkeypatch.setattr(adapter, "send_rich", fake_send_rich)

    result = asyncio.run(adapter.send("4", "hello", reply_to="reply-guid"))

    assert result.success is True
    assert captured == {
        "chat_id": "4",
        "text": "hello",
        "timeout": 20.0,
    }


def test_reply_threading_always_uses_gateway_reply_to(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False, reply_threading="always"))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["args"] = args
        captured["timeout"] = timeout
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(adapter.send("chat-guid", "hello", reply_to="reply-guid"))

    assert result.success is True
    assert captured["args"] == [
        "send-rich",
        "--chat",
        "chat-guid",
        "--json",
        "--text",
        "hello",
        "--reply-to",
        "reply-guid",
    ]
    assert captured["timeout"] == 8.0


def test_rich_send_auto_launches_bridge_when_not_ready(monkeypatch):
    adapter = ImsgAdapter(
        _make_config(
            unicode_format=False,
            reply_threading="always",
            auto_launch_bridge=True,
        )
    )
    calls = []

    async def fake_sleep(_delay):
        return None

    async def fake_run(cli_path, args, *, timeout):
        calls.append((args, timeout))
        if args[:2] == ["status", "--json"] and len(calls) == 1:
            return 0, '{"v2_ready":false,"bridge_version":0}', ""
        if args[:2] == ["launch", "--json"]:
            return 0, '{"success":true}', ""
        if args[:2] == ["status", "--json"]:
            return 0, '{"v2_ready":true,"bridge_version":2}', ""
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)
    monkeypatch.setattr(imsg_adapter_module.asyncio, "sleep", fake_sleep)

    result = asyncio.run(adapter.send("chat-guid", "hello", reply_to="reply-guid"))

    assert result.success is True
    assert calls == [
        (["status", "--json"], 5.0),
        (["launch", "--json"], 20.0),
        (["status", "--json"], 5.0),
        (
            [
                "send-rich",
                "--chat",
                "chat-guid",
                "--json",
                "--text",
                "hello",
                "--reply-to",
                "reply-guid",
            ],
            8.0,
        ),
    ]


def test_rich_send_force_relaunches_bridge_when_launch_is_not_enough(monkeypatch):
    adapter = ImsgAdapter(
        _make_config(
            unicode_format=False,
            reply_threading="always",
            auto_launch_bridge=True,
        )
    )
    calls = []
    status_calls = 0

    async def fake_sleep(_delay):
        return None

    async def fake_run(cli_path, args, *, timeout):
        nonlocal status_calls
        calls.append((args, timeout))
        if args[:2] == ["status", "--json"]:
            status_calls += 1
            if status_calls < 5:
                return 0, '{"v2_ready":false,"bridge_version":0}', ""
            return 0, '{"v2_ready":true,"bridge_version":2}', ""
        if args[:2] == ["launch", "--json"]:
            return 0, '{"status":"launched"}', ""
        if args[:3] == ["launch", "--kill-only", "--json"]:
            return 0, '{"status":"killed"}', ""
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)
    monkeypatch.setattr(imsg_adapter_module.asyncio, "sleep", fake_sleep)

    result = asyncio.run(adapter.send("chat-guid", "hello", reply_to="reply-guid"))

    assert result.success is True
    assert calls == [
        (["status", "--json"], 5.0),
        (["launch", "--json"], 20.0),
        (["status", "--json"], 5.0),
        (["status", "--json"], 5.0),
        (["status", "--json"], 5.0),
        (["launch", "--kill-only", "--json"], 20.0),
        (["launch", "--json"], 20.0),
        (["status", "--json"], 5.0),
        (
            [
                "send-rich",
                "--chat",
                "chat-guid",
                "--json",
                "--text",
                "hello",
                "--reply-to",
                "reply-guid",
            ],
            8.0,
        ),
    ]


def test_reply_threading_always_retries_each_message_after_failure(monkeypatch):
    CHAT_GUID_BY_ROWID.clear()
    adapter = ImsgAdapter(
        _make_config(
            unicode_format=False,
            reply_threading="always",
        )
    )
    calls = []

    async def fake_run(cli_path, args, *, timeout):
        calls.append(("run", args, timeout))
        return 1, '{"success":false,"error":"Timed out"}', ""

    async def fake_rpc(method, params):
        calls.append(("rpc", method, params))
        return {"id": "message-1"}

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)
    monkeypatch.setattr(adapter, "_rpc_call", fake_rpc)

    first = asyncio.run(adapter.send("4", "hello", reply_to="reply-guid"))
    second = asyncio.run(adapter.send("4", "again", reply_to="reply-guid-2"))

    assert first.success is True
    assert second.success is True
    assert calls == [
        (
            "run",
            [
                "send-rich",
                "--chat",
                "4",
                "--json",
                "--text",
                "hello",
                "--reply-to",
                "reply-guid",
            ],
            8.0,
        ),
        (
            "run",
            [
                "send-rich",
                "--chat",
                "4",
                "--json",
                "--text",
                "hello",
                "--reply-to",
                "reply-guid",
            ],
            8.0,
        ),
        ("rpc", "send", {"text": "hello", "transport": "applescript", "chat_id": 4}),
        (
            "run",
            [
                "send-rich",
                "--chat",
                "4",
                "--json",
                "--text",
                "again",
                "--reply-to",
                "reply-guid-2",
            ],
            8.0,
        ),
        (
            "run",
            [
                "send-rich",
                "--chat",
                "4",
                "--json",
                "--text",
                "again",
                "--reply-to",
                "reply-guid-2",
            ],
            8.0,
        ),
        ("rpc", "send", {"text": "again", "transport": "applescript", "chat_id": 4}),
    ]


def test_plain_send_uses_default_service_only_for_address(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False, default_service="sms"))
    address = "+1" + "555" + "555" + "0100"
    captured = {}

    async def fake_rpc(method, params):
        captured["method"] = method
        captured["params"] = params
        return {"id": "message-1"}

    monkeypatch.setattr(adapter, "_rpc_call", fake_rpc)

    result = asyncio.run(adapter.send("+15555550100", "hello"))

    assert result.success is True
    assert captured == {
        "method": "send",
        "params": {
            "text": "hello",
            "transport": "applescript",
            "to": address,
            "service": "sms",
        },
    }


def test_reply_threading_never_ignores_explicit_reply_to(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False, reply_threading="never"))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["args"] = args
        captured["timeout"] = timeout
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(
        adapter.send(
            "4",
            "hello",
            reply_to="gateway-reply-guid",
            metadata={"imsg": {"reply_to": "explicit-reply-guid"}},
        )
    )

    assert result.success is True
    assert captured["args"] == [
        "send-rich",
        "--chat",
        "4",
        "--json",
        "--text",
        "hello",
    ]
    assert captured["timeout"] == 20.0


def test_false_boolean_rich_metadata_does_not_force_rich(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["args"] = args
        captured["timeout"] = timeout
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(
        adapter.send("4", "hello", metadata={"imsg": {"force_rich": False}})
    )

    assert result.success is True
    assert captured["args"] == [
        "send-rich",
        "--chat",
        "4",
        "--json",
        "--text",
        "hello",
    ]
    assert captured["timeout"] == 20.0


def test_send_uses_rich_path_when_imsg_metadata_is_present(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["cli_path"] = cli_path
        captured["args"] = args
        captured["timeout"] = timeout
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(
        adapter.send(
            "iMessage;-;+15555550100",
            "pew pew",
            metadata={
                "imsg": {
                    "effect": "lasers",
                    "subject": "Status",
                    "format_ranges": [{"start": 0, "length": 3, "styles": ["bold"]}],
                }
            },
        )
    )

    assert result.success is True
    assert result.message_id == "message-1"
    assert captured["args"] == [
        "send-rich",
        "--chat",
        "iMessage;-;+15555550100",
        "--json",
        "--text",
        "pew pew",
        "--effect",
        "lasers",
        "--subject",
        "Status",
        "--format",
        '[{"start": 0, "length": 3, "styles": ["bold"]}]',
    ]


def test_send_uses_rich_path_for_explicit_reply_metadata(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["args"] = args
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(
        adapter.send(
            "iMessage;-;+15555550100",
            "threaded",
            reply_to="gateway-context-only",
            metadata={"imsg": {"reply_to": "explicit-reply-guid"}},
        )
    )

    assert result.success is True
    assert captured["args"] == [
        "send-rich",
        "--chat",
        "iMessage;-;+15555550100",
        "--json",
        "--text",
        "threaded",
        "--reply-to",
        "explicit-reply-guid",
    ]


def test_send_falls_back_to_plain_when_text_rich_send_fails(monkeypatch):
    CHAT_GUID_BY_ROWID.clear()
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    calls = []

    async def fake_run(cli_path, args, *, timeout):
        calls.append(("run", args))
        return 1, '{"success":false,"error":"Timed out"}', ""

    async def fake_rpc(method, params):
        calls.append(("rpc", method, params))
        return {"id": "message-1"}

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)
    monkeypatch.setattr(adapter, "_rpc_call", fake_rpc)

    result = asyncio.run(
        adapter.send(
            "4",
            "pew pew",
            metadata={"imsg": {"effect": "lasers"}},
        )
    )

    assert result.success is True
    assert result.message_id == "message-1"
    assert calls == [
        (
            "run",
            [
                "send-rich",
                "--chat",
                "4",
                "--json",
                "--text",
                "pew pew",
                "--effect",
                "lasers",
            ],
        ),
        (
            "rpc",
            "send",
            {"text": "pew pew", "transport": "applescript", "chat_id": 4},
        ),
    ]


def test_send_require_rich_does_not_fallback(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    calls = []

    async def fake_run(cli_path, args, *, timeout):
        calls.append(("run", args))
        return 1, '{"success":false,"error":"Timed out"}', ""

    async def fake_rpc(method, params):
        calls.append(("rpc", method, params))
        return {"id": "message-1"}

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)
    monkeypatch.setattr(adapter, "_rpc_call", fake_rpc)

    result = asyncio.run(
        adapter.send(
            "4",
            "pew pew",
            metadata={"imsg": {"effect": "lasers", "require_rich": True}},
        )
    )

    assert result.success is False
    assert "Timed out" in (result.error or "")
    assert len(calls) == 1
    assert calls[0][0] == "run"


def test_rich_send_resolves_numeric_chat_rowid_to_guid(monkeypatch, tmp_path):
    db_path = tmp_path / "chat.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute("create table chat (ROWID integer primary key, guid text)")
        conn.execute(
            "insert into chat (ROWID, guid) values (?, ?)",
            (4, "iMessage;-;+15555550100"),
        )
    adapter = ImsgAdapter(_make_config(db_path=str(db_path), unicode_format=False))
    captured = {}

    async def fake_run(cli_path, args, *, timeout):
        captured["args"] = args
        return 0, '{"guid":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    result = asyncio.run(
        adapter.send(
            "4",
            "pew pew",
            metadata={"imsg": {"effect": "lasers"}},
        )
    )

    assert result.success is True
    assert captured["args"][:4] == [
        "send-rich",
        "--chat",
        "iMessage;-;+15555550100",
        "--json",
    ]


def test_imsg_send_tool_metadata_uses_feature_based_send_request():
    metadata = imsg_tools_module._send_metadata(
        {
            "text": "hello",
            "reply_to": "message-guid",
            "effect": "gentle",
            "fallback_to_plain": False,
        }
    )

    assert metadata == {
        "imsg": {
            "reply_to": "message-guid",
            "effect": "gentle",
            "fallback_to_plain": False,
        }
    }


def test_imsg_tool_schema_guides_agents_to_send_action():
    schema = imsg_tools_module.IMSG_SCHEMA

    assert "always use action=send" in schema["description"]
    assert "plugin chooses plain vs rich transport" in schema["description"]
    assert "send" in schema["parameters"]["properties"]["action"]["enum"]
    assert "Prefer send" in schema["parameters"]["properties"]["action"]["description"]
    assert "Defaults true" in schema["parameters"]["properties"]["fallback_to_plain"]["description"]


def test_advanced_send_commands_build_expected_imsg_invocations(monkeypatch, tmp_path):
    CHAT_GUID_BY_ROWID.clear()
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    attachment = tmp_path / "photo.jpg"
    attachment.write_bytes(b"jpg")
    calls = []

    async def fake_run(cli_path, args, *, timeout):
        calls.append(args)
        return 0, '{"id":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    asyncio.run(adapter.send_multipart("chat-guid", [{"text": "hi"}, {"text": "there"}]))
    asyncio.run(adapter.send_attachment("chat-guid", str(attachment), reply_to="reply-guid"))
    asyncio.run(adapter.send_poll("4", "Dinner?", ["Pizza", "Sushi"], reply_to="reply-guid"))

    assert calls == [
        [
            "send-multipart",
            "--chat",
            "chat-guid",
            "--parts",
            '[{"text": "hi"}, {"text": "there"}]',
            "--json",
        ],
        [
            "send-attachment",
            "--chat",
            "chat-guid",
            "--file",
            str(attachment),
            "--json",
            "--reply-to",
            "reply-guid",
        ],
        [
            "poll",
            "send",
            "--chat",
            "4",
            "--question",
            "Dinner?",
            "--json",
            "--reply-to",
            "reply-guid",
            "--option",
            "Pizza",
            "--option",
            "Sushi",
        ],
    ]


def test_message_action_commands_build_expected_imsg_invocations(monkeypatch):
    adapter = ImsgAdapter(_make_config(unicode_format=False))
    calls = []

    async def fake_run(cli_path, args, *, timeout):
        calls.append(args)
        return 0, '{"id":"message-1"}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    asyncio.run(adapter.tapback("chat-guid", "msg-guid", "❤️"))
    asyncio.run(adapter.tapback("chat-guid", "msg-guid", "like", remove=True))
    asyncio.run(adapter.edit_imsg_message("chat-guid", "msg-guid", "updated"))
    asyncio.run(adapter.unsend_message("chat-guid", "msg-guid"))
    assert asyncio.run(adapter.delete_message("chat-guid", "msg-guid")) is True
    asyncio.run(adapter.notify_anyways("chat-guid", "msg-guid"))

    assert calls == [
        [
            "tapback",
            "--chat",
            "chat-guid",
            "--message",
            "msg-guid",
            "--kind",
            "love",
            "--json",
        ],
        [
            "tapback",
            "--chat",
            "chat-guid",
            "--message",
            "msg-guid",
            "--kind",
            "like",
            "--json",
            "--remove",
        ],
        [
            "edit",
            "--chat",
            "chat-guid",
            "--message",
            "msg-guid",
            "--new-text",
            "updated",
            "--json",
        ],
        ["unsend", "--chat", "chat-guid", "--message", "msg-guid", "--json"],
        ["delete-message", "--chat", "chat-guid", "--message", "msg-guid", "--json"],
        ["notify-anyways", "--chat", "chat-guid", "--message", "msg-guid", "--json"],
    ]


def test_imsg_platform_keeps_streaming_disabled_but_exposes_progress_edit():
    assert ImsgAdapter.SUPPORTS_MESSAGE_EDITING is False
    assert callable(ImsgAdapter(_make_config()).edit_imsg_message)


def test_plain_send_resolves_missing_rpc_message_id_from_chat_db(monkeypatch, tmp_path):
    db_path = tmp_path / "chat.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute("create table chat (ROWID integer primary key, guid text, chat_identifier text)")
        conn.execute("create table message (ROWID integer primary key, guid text, is_from_me integer)")
        conn.execute("create table chat_message_join (chat_id integer, message_id integer)")
        conn.execute(
            "insert into chat (ROWID, guid, chat_identifier) values (?, ?, ?)",
            (4, "iMessage;-;+15555550100", "+15555550100"),
        )
        conn.execute(
            "insert into message (ROWID, guid, is_from_me) values (?, ?, ?)",
            (11, "MESSAGE-GUID-11", 1),
        )
        conn.execute(
            "insert into chat_message_join (chat_id, message_id) values (?, ?)",
            (4, 11),
        )

    adapter = ImsgAdapter(_make_config(db_path=str(db_path), unicode_format=False))
    calls = []

    async def fake_rpc(method, params):
        calls.append((method, params))
        return {"status": "sent"}

    monkeypatch.setattr(adapter, "_current_max_rowid", lambda: 10)
    monkeypatch.setattr(adapter, "_rpc_call", fake_rpc)

    result = asyncio.run(adapter._send_plain("4", "hello", try_bridge=False))

    assert result.success is True
    assert result.message_id == "MESSAGE-GUID-11"
    assert calls == [("send", {"text": "hello", "transport": "applescript", "chat_id": 4})]


def test_search_identity_and_chat_management_commands(monkeypatch):
    adapter = ImsgAdapter(_make_config())
    calls = []

    async def fake_run(cli_path, args, *, timeout):
        calls.append(args)
        return 0, '{"ok":true}', ""

    monkeypatch.setattr(imsg_adapter_module, "_run_imsg", fake_run)

    asyncio.run(adapter.list_chats(limit=5))
    asyncio.run(adapter.history("4", limit=3, participants="+15555550100", start="2026-01-01T00:00:00Z"))
    asyncio.run(adapter.create_chat(["+15555550100", "person@example.com"], name="Crew", text="gm"))
    asyncio.run(adapter.set_chat_name("chat-guid", "New Name"))
    asyncio.run(adapter.set_chat_photo("chat-guid"))
    asyncio.run(adapter.add_chat_member("chat-guid", "+15555550101"))
    asyncio.run(adapter.remove_chat_member("chat-guid", "+15555550101"))
    asyncio.run(adapter.leave_chat("chat-guid"))
    asyncio.run(adapter.delete_chat("chat-guid"))
    asyncio.run(adapter.mark_chat("chat-guid", read=False))
    asyncio.run(adapter.search("pizza", match="exact", limit=2))
    asyncio.run(adapter.account(local=True))
    asyncio.run(adapter.whois("person@example.com", address_type="email", local=True))
    asyncio.run(adapter.nickname("+15555550100", local=True))

    assert calls == [
        ["chats", "--limit", "5", "--json"],
        [
            "history",
            "--chat-id",
            "4",
            "--limit",
            "3",
            "--json",
            "--participants",
            "+15555550100",
            "--start",
            "2026-01-01T00:00:00Z",
            "--attachments",
        ],
        [
            "chat-create",
            "--addresses",
            "+15555550100,person@example.com",
            "--json",
            "--name",
            "Crew",
            "--text",
            "gm",
        ],
        ["chat-name", "--chat", "chat-guid", "--name", "New Name", "--json"],
        ["chat-photo", "--chat", "chat-guid", "--json"],
        ["chat-add-member", "--chat", "chat-guid", "--address", "+15555550101", "--json"],
        ["chat-remove-member", "--chat", "chat-guid", "--address", "+15555550101", "--json"],
        ["chat-leave", "--chat", "chat-guid", "--json"],
        ["chat-delete", "--chat", "chat-guid", "--json"],
        ["chat-mark", "--chat", "chat-guid", "--unread", "--json"],
        ["search", "--query", "pizza", "--match", "exact", "--limit", "2", "--json"],
        ["account", "--json", "--local"],
        ["whois", "--address", "person@example.com", "--json", "--type", "email", "--local"],
        ["nickname", "--address", "+15555550100", "--json", "--local"],
    ]


def test_register_calls_register_platform():
    registered = {}

    class FakeCtx:
        def register_platform(self, **kwargs):
            registered.update(kwargs)

    register(FakeCtx())

    assert registered["name"] == "imsg"
    assert registered["label"] == "iMessage via imsg"
    assert registered["allowed_users_env"] == "IMSG_ALLOWED_USERS"
    assert registered["allow_all_env"] == "IMSG_ALLOW_ALL_USERS"
    assert registered["cron_deliver_env_var"] == "IMSG_HOME_CHANNEL"
    assert callable(registered["standalone_sender_fn"])
    assert callable(registered["apply_yaml_config_fn"])
    assert "iMessage" in registered["platform_hint"]


def test_package_registers_imsg_platform_and_tool():
    package_register = sys.modules[PACKAGE_NAME].register

    registered_platform = {}
    registered_tool = {}

    class FakeCtx:
        def register_platform(self, **kwargs):
            registered_platform.update(kwargs)

        def register_tool(self, **kwargs):
            registered_tool.update(kwargs)

    package_register(FakeCtx())

    assert registered_platform["name"] == "imsg"
    assert registered_tool["name"] == "imsg"
    assert registered_tool["toolset"] == "imsg"
    assert callable(registered_tool["handler"])
