# Hermes iMessage Platform Plugin

Hermes user plugin for local iMessage delivery through the `imsg` CLI.

## Features

- Always-on Hermes gateway platform named `imsg`
- Inbound watch with persisted `last_seen_rowid`
- Outbound text, file, image, document, typing, read, and tapback support
- Agent-facing `imsg send` action with automatic plain/rich transport selection
- Advanced `imsg` toolset for effects, polls, edit/unsend/delete,
  notify-anyways, chat management, search, account, whois, and nicknames
- YAML/env config bridge for `~/.hermes/config.yaml`
- Standalone sender hook for cron/out-of-process delivery

## Install

For local development, symlink this repo into Hermes' user plugin directory:

```bash
mkdir -p ~/.hermes/plugins
ln -s ~/git/MaudeCode/hermes-imsg-platform ~/.hermes/plugins/hermes-imsg-platform
```

Then enable the plugin in `~/.hermes/config.yaml`:

```yaml
plugins:
  enabled:
    - hermes-imsg-platform
```

The iMessage platform should also include the `imsg` toolset if you want the
agent to use advanced iMessage actions from iMessage conversations:

```yaml
platform_toolsets:
  imsg:
    - imsg
```

Restart the Hermes gateway after changing installed plugins or platform
toolsets.

## Settings

Configure the platform under `imsg:` in `~/.hermes/config.yaml`.

```yaml
imsg:
  enabled: true
  allow_all_users: false
  allowed_users:
    - "+15555550100"
  reply_threading: explicit
  reply_threading_timeout_seconds: 8
  plain_send_timeout_seconds: 20
  send_typing: true
  mark_read: true
  enable_attachments: true
  enable_reactions: true
```

Common settings:

- `reply_threading`: `explicit`, `always`, or `never`.
  - `explicit`: only send threaded replies when the agent explicitly includes `reply_to`.
  - `always`: thread normal agent replies when Hermes provides a source message id.
  - `never`: never use threaded reply metadata.
- `reply_threading_timeout_seconds`: timeout for automatic threaded reply attempts.
- `plain_send_timeout_seconds`: timeout for normal plain sends.
- `allowed_users`: phone numbers or email handles allowed to message the agent.
- `allow_all_users`: allow any inbound iMessage sender.
- `allowed_group_ids`: group chat row ids or identifiers the agent may answer in.
- `home_channel`: default iMessage target for notifications and cron delivery.
- `send_typing`: send typing indicators while the agent works.
- `mark_read`: mark accepted inbound messages as read.
- `enable_attachments`: include attachments from inbound watch events.
- `enable_reactions`: include reaction events from inbound watch events.
- `default_reaction`: tapback reaction to use when no reaction is specified.
- `unicode_format`: render a small Markdown subset into iMessage-friendly text.
- `chat_id`: optional watch filter for a single chat.
- `cli_path`, `db_path`, `state_path`: advanced local path overrides.

The legacy `use_rich_replies: true` setting is still accepted as an alias for
`reply_threading: always`, but new config should use `reply_threading`.

## Agent Usage

The agent should use `action: "send"` for outbound iMessages. It should not
choose a transport. For existing chats, the adapter uses imsg's IMCore bridge
for both plain and rich sends. Direct addresses and bridge failures fall back
to imsg's bounded AppleScript RPC transport.

Plain text:

```json
{"action":"send","chat_id":"1","text":"On it."}
```

Rich effect:

```json
{"action":"send","chat_id":"1","text":"Done","effect":"gentle"}
```

Threaded rich reply:

```json
{"action":"send","chat_id":"1","text":"Yep","reply_to":"MESSAGE-GUID"}
```

Formatting:

```json
{
  "action": "send",
  "chat_id": "1",
  "text": "Important update",
  "format_ranges": [{"start": 0, "length": 9, "styles": ["bold"]}]
}
```

If rich transport fails for a text send, the adapter falls back to plain text by
default. Set `require_rich: true` when losing the rich feature would make the
message wrong.

Use separate actions for operations that are not simple sends: `poll`,
`tapback`, `edit`, `unsend`, `delete_message`, `notify_anyways`, chat
management, search, account, whois, and nickname lookups.

## Test

Run tests against a local Hermes checkout:

```bash
PYTHONPATH=/path/to/hermes-agent \
  uv run --with pytest --with pytest-asyncio --with pyyaml python -m pytest -q
```
