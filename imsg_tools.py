"""Agent-facing imsg tools for the Hermes iMessage platform plugin."""

from __future__ import annotations

from typing import Any

from gateway.config import Platform, PlatformConfig, load_gateway_config
try:
    from .adapter import ImsgAdapter, _env_enablement, check_imsg_requirements
except ImportError:  # pragma: no cover - direct pytest import from plugin root
    from adapter import ImsgAdapter, _env_enablement, check_imsg_requirements
from tools.registry import tool_error, tool_result


IMSG_SCHEMA = {
    "name": "imsg",
    "description": (
        "Use local iMessage. For outbound messages, always use action=send and add "
        "optional fields like effect, subject, reply_to, format_ranges, file_path, "
        "fallback_to_plain, or require_rich; the plugin chooses plain vs rich transport. "
        "Use separate actions for polls, tapbacks, edit/unsend/delete, notify-anyways, "
        "chat management, search, account, whois, and nicknames."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "action": {
                "type": "string",
                "enum": [
                    "status",
                    "send",
                    "send_rich",
                    "send_multipart",
                    "send_attachment",
                    "poll",
                    "tapback",
                    "edit",
                    "unsend",
                    "delete_message",
                    "notify_anyways",
                    "chats",
                    "group",
                    "history",
                    "chat_create",
                    "chat_name",
                    "chat_photo",
                    "chat_add_member",
                    "chat_remove_member",
                    "chat_leave",
                    "chat_delete",
                    "chat_mark",
                    "search",
                    "account",
                    "whois",
                    "nickname",
                ],
                "description": (
                    "The imsg operation. Prefer send for all outbound text/file messages; "
                    "send_rich is a compatibility alias, not the normal choice."
                ),
            },
            "chat_id": {
                "type": "string",
                "description": "Messages chat rowid or chat guid/identifier, depending on action.",
            },
            "text": {"type": "string", "description": "Message text or replacement text. With action=send, text alone uses plain reliable send."},
            "file_path": {"type": "string", "description": "Local file path for action=send attachments, send_attachment, or chat_photo."},
            "message_id": {"type": "string", "description": "Target message guid/id for tapback, edit, unsend, delete, or notify-anyways."},
            "effect": {"type": "string", "description": "With action=send, request an iMessage effect: impact, loud, gentle, invisibleink, confetti, lasers, balloons, fireworks, echo, spotlight, celebration."},
            "subject": {"type": "string", "description": "With action=send, add a rich-send subject line."},
            "reply_to": {"type": "string", "description": "With action=send, explicitly request a threaded rich reply to this message guid."},
            "format_ranges": {
                "type": ["array", "string"],
                "description": "With action=send, request rich text ranges, e.g. [{\"start\":0,\"length\":5,\"styles\":[\"bold\"]}].",
            },
            "parts": {
                "type": "array",
                "items": {"type": "object"},
                "description": "Multipart send parts, e.g. [{\"text\":\"hello\"},{\"text\":\"world\"}].",
            },
            "question": {"type": "string", "description": "Poll question."},
            "options": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Poll options, at least two.",
            },
            "kind": {"type": "string", "description": "Tapback kind or emoji: love, like, dislike, laugh, emphasize, question."},
            "remove": {"type": "boolean", "description": "Remove a tapback instead of adding it."},
            "addresses": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Phone numbers or emails for chat_create.",
            },
            "address": {"type": "string", "description": "Phone/email for member, whois, or nickname actions."},
            "address_type": {"type": "string", "enum": ["phone", "email"], "description": "Optional whois address type."},
            "name": {"type": "string", "description": "Group chat name."},
            "query": {"type": "string", "description": "Search query."},
            "match": {"type": "string", "enum": ["contains", "exact"], "description": "Search match mode."},
            "limit": {"type": "integer", "description": "Result limit for chats/history/search."},
            "participants": {"type": "string", "description": "History participant handle filter."},
            "start": {"type": "string", "description": "History ISO8601 start time."},
            "end": {"type": "string", "description": "History ISO8601 end time."},
            "local": {"type": "boolean", "description": "Use local database fallback for account/whois/nickname."},
            "read": {"type": "boolean", "description": "For chat_mark, true marks read and false marks unread."},
            "transport": {"type": "string", "enum": ["auto", "dylib", "applescript"], "description": "Attachment transport."},
            "audio": {"type": "boolean", "description": "Send attachment as audio message."},
            "fallback_to_plain": {"type": "boolean", "description": "With action=send and rich text features, allow fallback to plain text if rich transport fails. Defaults true."},
            "require_rich": {"type": "boolean", "description": "With action=send, fail instead of falling back when the requested rich feature must be preserved."},
            "no_dd_scan": {"type": "boolean", "description": "Disable data-detector scan deferral for rich sends."},
        },
        "required": ["action"],
    },
}


def _coerce_limit(raw: Any, default: int = 50) -> int:
    try:
        value = int(raw)
    except Exception:
        value = default
    return max(1, min(value, 500))


def _configured_adapter() -> ImsgAdapter:
    platform = Platform("imsg")
    try:
        config = load_gateway_config()
        pconfig = config.platforms.get(platform)
    except Exception:
        pconfig = None
    if pconfig is None:
        pconfig = PlatformConfig(enabled=True, extra=_env_enablement() or {"enabled": True})

    try:
        from gateway.run import _gateway_runner_ref

        runner = _gateway_runner_ref()
        adapter = runner.adapters.get(platform) if runner is not None else None
        if isinstance(adapter, ImsgAdapter):
            return adapter
    except Exception:
        pass

    return ImsgAdapter(pconfig)


def _require_chat(args: dict[str, Any]) -> str | None:
    chat_id = str(args.get("chat_id") or "").strip()
    return chat_id or None


def _send_metadata(args: dict[str, Any], *, force_rich: bool = False) -> dict[str, Any] | None:
    imsg: dict[str, Any] = {}
    for arg_key, metadata_key in (
        ("file_path", "file_path"),
        ("effect", "effect"),
        ("subject", "subject"),
        ("reply_to", "reply_to"),
        ("format_ranges", "format_ranges"),
        ("no_dd_scan", "no_dd_scan"),
        ("fallback_to_plain", "fallback_to_plain"),
        ("require_rich", "require_rich"),
    ):
        if arg_key in args and args[arg_key] is not None:
            imsg[metadata_key] = args[arg_key]
    if force_rich:
        imsg["force_rich"] = True
    return {"imsg": imsg} if imsg else None


async def _handle_imsg_async(args: dict[str, Any], **_kw: Any) -> str:
    action = str(args.get("action") or "").strip().lower()
    adapter = _configured_adapter()

    if action == "status":
        return tool_result(await adapter.get_capabilities())
    if action in {"send", "send_rich"}:
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error(f"chat_id is required for {action}")
        result = await adapter.send(
            chat_id,
            str(args.get("text") or ""),
            metadata=_send_metadata(args, force_rich=action == "send_rich"),
        )
        return tool_result(result.__dict__) if result.success else tool_error(result.error or f"{action} failed")
    if action == "send_multipart":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for send_multipart")
        result = await adapter.send_multipart(
            chat_id,
            args.get("parts") or [],
            effect=args.get("effect"),
            subject=args.get("subject"),
        )
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "send_multipart failed")
    if action == "send_attachment":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for send_attachment")
        result = await adapter.send_attachment(
            chat_id,
            str(args.get("file_path") or ""),
            reply_to=args.get("reply_to"),
            transport=args.get("transport"),
            audio=bool(args.get("audio")),
        )
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "send_attachment failed")
    if action == "poll":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for poll")
        result = await adapter.send_poll(
            chat_id,
            str(args.get("question") or ""),
            args.get("options") or [],
            reply_to=args.get("reply_to"),
        )
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "poll failed")
    if action == "tapback":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for tapback")
        result = await adapter.tapback(
            chat_id,
            str(args.get("message_id") or ""),
            str(args.get("kind") or "like"),
            remove=bool(args.get("remove")),
        )
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "tapback failed")
    if action == "edit":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for edit")
        result = await adapter.edit_imsg_message(chat_id, str(args.get("message_id") or ""), str(args.get("text") or ""))
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "edit failed")
    if action == "unsend":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for unsend")
        result = await adapter.unsend_message(chat_id, str(args.get("message_id") or ""))
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "unsend failed")
    if action == "delete_message":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for delete_message")
        return tool_result({"success": await adapter.delete_message(chat_id, str(args.get("message_id") or ""))})
    if action == "notify_anyways":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for notify_anyways")
        result = await adapter.notify_anyways(chat_id, str(args.get("message_id") or ""))
        return tool_result(result.__dict__) if result.success else tool_error(result.error or "notify_anyways failed")
    if action == "chats":
        return tool_result(await adapter.list_chats(limit=_coerce_limit(args.get("limit"))))
    if action == "group":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for group")
        return tool_result(await adapter.group_info(chat_id))
    if action == "history":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for history")
        return tool_result(await adapter.history(
            chat_id,
            limit=_coerce_limit(args.get("limit")),
            participants=args.get("participants"),
            start=args.get("start"),
            end=args.get("end"),
        ))
    if action == "chat_create":
        return tool_result(await adapter.create_chat(args.get("addresses") or [], name=args.get("name"), text=args.get("text")))
    if action == "chat_name":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_name")
        return tool_result(await adapter.set_chat_name(chat_id, str(args.get("name") or "")))
    if action == "chat_photo":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_photo")
        return tool_result(await adapter.set_chat_photo(chat_id, args.get("file_path")))
    if action == "chat_add_member":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_add_member")
        return tool_result(await adapter.add_chat_member(chat_id, str(args.get("address") or "")))
    if action == "chat_remove_member":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_remove_member")
        return tool_result(await adapter.remove_chat_member(chat_id, str(args.get("address") or "")))
    if action == "chat_leave":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_leave")
        return tool_result(await adapter.leave_chat(chat_id))
    if action == "chat_delete":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_delete")
        return tool_result(await adapter.delete_chat(chat_id))
    if action == "chat_mark":
        chat_id = _require_chat(args)
        if not chat_id:
            return tool_error("chat_id is required for chat_mark")
        return tool_result(await adapter.mark_chat(chat_id, read=bool(args.get("read", True))))
    if action == "search":
        return tool_result(await adapter.search(
            str(args.get("query") or ""),
            match=str(args.get("match") or "contains"),
            limit=_coerce_limit(args.get("limit")),
        ))
    if action == "account":
        return tool_result(await adapter.account(local=bool(args.get("local"))))
    if action == "whois":
        return tool_result(await adapter.whois(
            str(args.get("address") or ""),
            address_type=args.get("address_type"),
            local=bool(args.get("local")),
        ))
    if action == "nickname":
        return tool_result(await adapter.nickname(str(args.get("address") or ""), local=bool(args.get("local"))))

    return tool_error(f"Unknown imsg action: {action}")


def handle_imsg(args: dict[str, Any], **kw: Any) -> str:
    from model_tools import _run_async

    return _run_async(_handle_imsg_async(args, **kw))
