# mssgs-bridge

A Matrix / [Beeper](https://www.beeper.com/) puppeting bridge (`mautrix-go` `bridgev2`) for [mssgs (`mss.gs`)](https://mss.gs), powered by the official local MCP server built into the `mssgs` desktop application.

Because `mssgs-bridge` talks to your signed-in `mssgs` desktop app over localhost (`http://127.0.0.1:7444/mcp`) and connects to Beeper via `bbctl` over appservice WebSockets with end-to-bridge encryption (`goolm`), **both E2EE on `mss.gs` and E2BE on Beeper stay local to your machine** — no protocol reverse-engineering, no public ports, and no self-hosted Matrix homeserver required.

## Feature Matrix

| Feature | Beeper → `mss.gs` | `mss.gs` → Beeper | Notes |
| --- | :---: | :---: | --- |
| DMs (including E2EE DMs) | ✅ | ✅ | Requires **Access all DMs** in `mssgs` Settings → MCP |
| Community server channels | ✅ | ✅ | Grouped into Matrix Spaces per server (`create_server_spaces`) |
| Markdown & rich formatting | ✅ | ✅ | Matrix HTML ↔ Markdown (bold, italic, code, quotes, links) |
| Replies / quoting | ✅ | ✅ | `reply_message` / `reply_to` |
| Edits & deletions | ✅ | ✅ | `edit_message` / `delete_message` + SSE edit/delete events |
| Emoji reactions | ✅ | ✅ | `add_reaction` / `remove_reaction` |
| Images, video, audio, files | ✅ | ✅ | Base64 upload up to account limit; image dimensions decoded |
| View-once (`onetime_view`) media | — | ✅ | Uses Beeper `resolve_media` + `view_limited_media` (opened only on tap) |
| Embed cards & link previews | — | ✅ | Bot/webhook cards + `BeeperLinkPreviews` via `get_message` |
| Shared locations | ✅ | ✅ | Native `m.location` (`geo:lat,lon`) |
| `@mentions` | ✅ | ✅ | `mention_user` outbound + `m.mentions` inbound |
| Typing indicators | ✅ | ✅ | `set_typing`/`stop_typing` + SSE `notifications/mssgs/typing` |
| Read receipts | ✅ | ✅ | `mark_channel_read` + `confirmed_timestamp` sync |
| Active viewing indicator | ✅ | — | Beeper `viewing_chat` → `enter_dm_chat` / `leave_dm_chat` |
| Channel / server mutes | ✅ | ✅ | `mute_channel`/`unmute_channel` + `list_mutes` sync |
| Blocking / unblocking users | ✅ | ✅ | `block_user`/`unblock_user` + `list_blocked` sync |
| Incoming DM requests | ✅ | ✅ | Surfaced as Beeper Message Requests (`accept_dm_request` / `deny_dm_request`) |
| Contacts & user search | ✅ | — | `list_friends` + exposed DM partners in Beeper New Chat |
| Incoming voice call notices | — | ✅ | SSE `notifications/mssgs/call` notice in DM portal |
| History backfill | — | ✅ | Up to 200 recent cached messages per channel via `read_channel` |
| Official `mssgs` brand icon | — | ✅ | Embedded PNG auto-uploaded on first start |

## Requirements

1. **mssgs desktop app** from [mss.gs/downloads](https://mss.gs/en/downloads) (Linux, macOS, or Windows — *not* the web app or Mac App Store build), running and signed in.
2. **Go 1.25+** (with `GOEXPERIMENT=jsonv2` and CGO enabled for SQLite).
3. **[`bbctl`](https://github.com/beeper/bridge-manager)** (Beeper Bridge Manager) if connecting to Beeper, or any standard Matrix homeserver (Synapse, etc.).

## 1. Enable the Local MCP Server in `mssgs`

In the `mssgs` desktop app:
1. Open **Settings → MCP** and enable **Enable local MCP server**.
2. Enable the permissions you want bridged:
   - **Allow sending messages** (required for sending, replies, edits, deletes, reactions, typing, viewing indicator, view-once opening)
   - **Access all DMs** (and pick any community server channels under **Exposed channels**)
   - **Account & privacy** (for read receipts, friends/contacts, mutes, blocks)
   - **DM requests** (for incoming DM requests)
   - **Social / profiles** (for user avatars & display names)
3. Under **Access tokens → New token**, create a token (e.g., `beeper-bridge`) and save it to `~/.config/mssgs-beeper/mcp.token` (`chmod 600`).

## 2. Build `mssgs-bridge`

```bash
git clone https://github.com/DeviaVir/mssgs-bridge.git
cd mssgs-bridge
make test
make install   # installs to ~/.local/bin/mssgs-bridge
```

## 3. Connect to Beeper with `bbctl`

```bash
# Authenticate bbctl with your Beeper account
bbctl login

# Register sh-mssgs and generate ~/.config/mssgs-beeper/config.yaml
./scripts/setup-beeper.sh
```

Or configure manually with `bbctl config --type bridgev2 -o ~/.config/mssgs-beeper/config.yaml sh-mssgs` and add the `network:` block:

```yaml
network:
  default_mcp_url: http://127.0.0.1:7444/mcp
  asset_base_url: https://app.mss.gs
  poll_interval_seconds: 15
  backfill_limit: 50
  create_server_spaces: true
  include_server_in_channel_name: true
  bridge_dm_requests: true
  bridge_call_notifications: true
  sync_viewing_chat: true
```

Start the bridge:

```bash
mssgs-bridge -c ~/.config/mssgs-beeper/config.yaml
```

## 4. Link Your `mssgs` Account in Beeper

In Beeper (desktop or mobile), start a DM with `@sh-mssgsbot:beeper.local` and send:

```text
login mcp-token ~/.config/mssgs-beeper/mcp.token http://127.0.0.1:7444/mcp
```

*(You can also run `login` interactively and paste either a token file path or the raw Bearer token.)*

### Bot Commands

Message `@sh-mssgsbot:beeper.local` with:
- `status` — show connected account, upload limit, and subscription count
- `sync` — force an immediate resync of channels, friends, mutes, blocks, and DM requests
- `channels` — list exposed channels and live/poll sync mode
- `dm-requests` / `accept-dm <request_id>` / `deny-dm <request_id>` — manage incoming DM requests
- `call-status` — check active or ringing DM voice calls

## Running as a `systemd --user` Service (Linux)

Save to `~/.config/systemd/user/mssgs-bridge.service`:

```ini
[Unit]
Description=Self-hosted Beeper bridge for mss.gs (sh-mssgs)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=%h/.local/share/mssgs-beeper
ExecStart=%h/.local/bin/mssgs-bridge -c %h/.config/mssgs-beeper/config.yaml
Restart=on-failure
RestartSec=5s

[Install]
WantedBy=default.target
```

Then enable and start:

```bash
systemctl --user daemon-reload
systemctl --user enable --now mssgs-bridge.service
```

## License

MPL-2.0 — see [LICENSE](LICENSE).
