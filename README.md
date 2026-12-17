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
| Edits & deletions | ✅ | ✅ | Multipart-safe edits, deletions, and catch-up fingerprint reconciliation |
| Emoji reactions | ✅ | ✅ | `add_reaction`/`remove_reaction` + inbound SSE & backfill reactions |
| Custom emojis & sticker packs | ✅ | ✅ | `StickerImportingNetworkAPI` (`list_custom_emojis`/`list_stickers`) + inline `<img data-mx-emoticon>` |
| Pinned messages | ✅ | ✅ | `m.room.pinned_events` sync both ways + `!mssgs pin` / `unpin` / `pins` |
| Images, video, audio, files, stickers | ✅ | ✅ | Base64 upload up to account limit; PNG/JPEG/GIF/WebP dimensions decoded |
| View-once (`onetime_view`) media | — | ✅ | Beeper `resolve_media` + `view_limited_media` (opened once, only on tap); the local copy is deleted after upload |
| Disappearing messages | — | ✅ | Bridged as a notice to open them in `mssgs`; set `bridge_disappearing_messages` to bridge their content. Removed when `mssgs` deletes them |
| Embed cards & link previews | — | ✅ | Bot/webhook cards + `BeeperLinkPreviews` via `get_message` |
| Shared locations | ✅ | ✅ | Native `m.location` (`geo:lat,lon`) |
| `@mentions` | ✅ | ✅ | `mention_user` outbound + `m.mentions` inbound |
| Typing indicators | ✅ | ✅ | `set_typing`/`stop_typing` + SSE `notifications/mssgs/typing` |
| Read receipts | ✅ | ✅ | `mark_channel_read` + `confirmed_timestamp` sync |
| Active viewing indicator | ✅ | — | Beeper `viewing_chat` → `enter_dm_chat` / `leave_dm_chat` |
| Adaptive live subscriptions | — | ✅ | Prioritizes viewed chat & DMs; LRU-rotates idle bridge-owned slots + 200-msg catch-up |
| Channel / server mutes | ✅ | ✅ | `mute_channel`/`unmute_channel` + live `list_mutes` diff sync |
| Blocking / unblocking users | ✅ | ✅ | `block_user`/`unblock_user` + live `list_blocked` diff sync |
| Incoming DM requests | ✅ | ✅ | Beeper Message Requests with seamless in-place `ReIDPortal` on acceptance |
| Managed server/channel rename & icon | ✅ | ✅ | `update_channel`, `update_server`, and `set_server_icon` |
| Contacts & user search | ✅ | — | `list_friends` + exposed DM partners in Beeper New Chat |
| Incoming voice call notices | — | ✅ | SSE `notifications/mssgs/call` notice in DM portal |
| History backfill | — | ✅ | Chronologically sorted, up to 200 recent cached messages per channel |
| Official `mssgs` brand icon | — | ✅ | Embedded PNG auto-uploaded on first start |

### Security Guardrails
- **Local MCP allowlist & no redirects**: `allowed_mcp_hosts` defaults to `127.0.0.1`, `localhost`, and `::1`; HTTP redirects are disabled on MCP requests.
- **Scoped `token_file` paths**: `token_file` paths must resolve to a regular file inside `allowed_token_dirs` (defaults to `~/.config/mssgs-beeper`).
- **Account-mismatch lock**: if the desktop app switches to a different `mssgs` account, the bridge halts syncing (`BadCredentials`) instead of crossing accounts.
- **SSRF-safe media downloads**: outbound attachment/preview fetches block private, loopback, and link-local IPs across all redirect hops and reject oversized payloads instead of silently truncating.
- **Management-room command privacy**: account-inspecting bot commands (`channels`, `dm-requests`, `status`, `stories`, `mentions`, `emoji-packs`) are restricted to your bridge management room.

## Requirements

1. **mssgs desktop app** from [mss.gs/downloads](https://mss.gs/en/downloads) (Linux, macOS, or Windows — *not* the web app or Mac App Store build), running and signed in.
2. **[`bbctl`](https://github.com/beeper/bridge-manager)** (Beeper Bridge Manager) if connecting to Beeper, or any standard Matrix homeserver (Synapse, etc.).
3. If building from source: **Go 1.26+** with `GOEXPERIMENT=jsonv2` and CGO enabled (SQLite).

## 1. Enable the Local MCP Server in `mssgs`

In the `mssgs` desktop app:
1. Open **Settings → MCP** and enable **Enable local MCP server**.
2. Enable the permissions you want bridged:
   - **Allow sending messages** (sending, replies, edits, deletes, reactions, pins, typing, viewing indicator, view-once opening)
   - **Access all DMs** and/or select community channels under **Exposed channels**
   - **Account & privacy** (read receipts, friends/contacts, mutes, blocks, stickers)
   - **DM requests** (incoming DM requests)
   - **Social / profiles** (user avatars, display names, stories)
   - **Server management** (optional: renaming channels/servers, setting server icons, server custom emoji packs)
3. Under **Access tokens → New token**, create a token (e.g., `beeper-bridge`) and save it to `~/.config/mssgs-beeper/mcp.token` (`chmod 600`).

## 2. Install `mssgs-bridge`

### Option A: Prebuilt Release Binary (Linux & macOS)

```bash
curl -fsSL https://raw.githubusercontent.com/DeviaVir/mssgs-bridge/main/scripts/install.sh | bash
```

*(Downloads the matching binary from GitHub Releases and verifies `SHA256SUMS.txt`.)*

### Option B: Build from Source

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

Message `@sh-mssgsbot:beeper.local` (or use `!mssgs <cmd>` inside a bridged room for room-scoped commands):
- `status` — show connected account, upload limit, and subscription count
- `sync` — force an immediate resync of channels, friends, mutes, blocks, pins, and DM requests
- `channels` — list exposed channels and live/poll sync mode
- `dm-requests` / `accept-dm <request_id>` / `deny-dm <request_id>` — manage incoming DM requests
- `pin [message_id]` / `unpin [message_id]` / `pins` — pin, unpin (reply to a message in any bridged room), or list pinned messages
- `stories [username]` — list unseen stories or get links to a user's active stories
- `search <query>` — search message history across exposed community server channels
- `mentions` — show recent `@mentions` across exposed channels
- `emoji-packs` — list importable `mssgs` sticker and server custom emoji packs
- `call-status` — check active or ringing DM voice calls

## Running as a Background Service

Ready-to-use service templates are included in [contrib/](contrib/):
- **Linux (`systemd --user`)**: copy [contrib/mssgs-bridge.service](contrib/mssgs-bridge.service) to `~/.config/systemd/user/` and run `systemctl --user enable --now mssgs-bridge.service`
- **macOS (`launchd`)**: copy [contrib/com.mssgs.bridge.plist](contrib/com.mssgs.bridge.plist) to `~/Library/LaunchAgents/`, replace `REPLACE_USER`, and run `launchctl load -w ~/Library/LaunchAgents/com.mssgs.bridge.plist`

## License

MPL-2.0 — see [LICENSE](LICENSE).
