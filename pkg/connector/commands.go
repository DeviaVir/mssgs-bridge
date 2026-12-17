package connector

import (
	"fmt"
	"strings"

	"maunium.net/go/mautrix/bridgev2/commands"
)

// RegisterCommands adds mssgs-specific utility commands to the bridge bot command processor.
func RegisterCommands(proc *commands.Processor) {
	proc.AddHandlers(
		&commands.FullHandler{
			Func: fnSync,
			Name: "sync",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Force an immediate resync of exposed mssgs channels, friends, mutes, blocks, and DM requests.",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnChannels,
			Name: "channels",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "List exposed mssgs channels and live subscription status.",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnDMRequests,
			Name: "dm-requests",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "List open incoming mssgs DM requests.",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnAcceptDM,
			Name: "accept-dm",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Accept an incoming mssgs DM request.",
				Args:        "<_request_id_>",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnDenyDM,
			Name: "deny-dm",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Deny an incoming mssgs DM request.",
				Args:        "<_request_id_>",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnCallStatus,
			Name: "call-status",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Check active or ringing mssgs DM voice call status.",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnStatus,
			Name: "status",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Show connected mssgs account, MCP URL, upload limit, and subscription count.",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnPin,
			Name: "pin",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Pin a message in the current bridged mssgs channel (reply to a message or pass a message_id).",
				Args:        "[_message_id_]",
			},
			RequiresLogin:  true,
			RequiresPortal: true,
		},
		&commands.FullHandler{
			Func: fnUnpin,
			Name: "unpin",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Unpin a message in the current bridged mssgs channel (reply to a message or pass a message_id).",
				Args:        "[_message_id_]",
			},
			RequiresLogin:  true,
			RequiresPortal: true,
		},
		&commands.FullHandler{
			Func: fnPins,
			Name: "pins",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "List pinned messages in the current bridged mssgs channel and refresh m.room.pinned_events.",
			},
			RequiresLogin:  true,
			RequiresPortal: true,
		},
		&commands.FullHandler{
			Func: fnStories,
			Name: "stories",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "List people with unseen mssgs stories, or view a user's active stories by username/user_guid.",
				Args:        "[_username_or_user_guid_]",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnSearch,
			Name: "search",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Search message history across exposed community server channels.",
				Args:        "<_query_>",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnMentions,
			Name: "mentions",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "Show recent messages that @mentioned you across exposed mssgs channels.",
			},
			RequiresLogin: true,
		},
		&commands.FullHandler{
			Func: fnEmojiPacks,
			Name: "emoji-packs",
			Help: commands.HelpMeta{
				Section:     commands.HelpSectionGeneral,
				Description: "List available mssgs sticker and server custom emoji packs for import.",
			},
			RequiresLogin: true,
		},
	)
}

func getClient(ce *commands.Event) (*MssgsClient, bool) {
	login := ce.User.GetDefaultLogin()
	if login == nil {
		ce.Reply("You are not logged into mssgs.")
		return nil, false
	}
	cli, ok := login.Client.(*MssgsClient)
	if !ok || cli == nil {
		ce.Reply("mssgs client is not initialized.")
		return nil, false
	}
	return cli, true
}

func requireManagementRoom(ce *commands.Event) bool {
	if ce.RoomID != ce.User.ManagementRoom {
		ce.Reply("This command may reveal private account information and can only be run in your bridge management room.")
		return false
	}
	return true
}

func fnSync(ce *commands.Event) {
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if !cli.IsLoggedIn() {
		ce.Reply("mssgs MCP server is currently disconnected.")
		return
	}
	cli.syncAll(ce.Ctx, true)
	ce.Reply("Resynced exposed mssgs channels, friends, mutes, blocks, and DM requests.")
}

func fnChannels(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if !cli.IsLoggedIn() {
		ce.Reply("mssgs MCP server is currently disconnected.")
		return
	}
	channels, err := cli.mcp.ListChannels(ce.Ctx)
	if err != nil {
		ce.Reply("Failed to list channels: %v", err)
		return
	}
	if len(channels) == 0 {
		ce.Reply("No channels are currently exposed in mssgs Settings -> MCP.")
		return
	}
	cli.mu.RLock()
	var lines []string
	for _, ch := range channels {
		subMark := "poll"
		if cli.subscribed[ch.ChannelGUID] {
			subMark = "live"
		}
		lines = append(lines, fmt.Sprintf("- **%s** (%s, `%s`, %s)", ch.Name, ch.ServerName, ch.Type, subMark))
	}
	cli.mu.RUnlock()
	ce.Reply("Exposed mssgs channels (%d):\n%s", len(channels), strings.Join(lines, "\n"))
}

func fnDMRequests(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if !cli.IsLoggedIn() {
		ce.Reply("mssgs MCP server is currently disconnected.")
		return
	}
	reqs, err := cli.mcp.ViewDMRequests(ce.Ctx)
	if err != nil {
		ce.Reply("Failed to fetch DM requests: %v", err)
		return
	}
	if len(reqs) == 0 {
		ce.Reply("No open incoming DM requests.")
		return
	}
	var lines []string
	for _, r := range reqs {
		lines = append(lines, fmt.Sprintf("- **%s** (`@%s`) — request_id: `%s`", r.EffectiveName(), r.Username, r.EffectiveID()))
	}
	ce.Reply("Open DM requests (%d):\n%s\n\nUse `accept-dm <request_id>` or `deny-dm <request_id>`.", len(reqs), strings.Join(lines, "\n"))
}

func fnAcceptDM(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if len(ce.Args) < 1 {
		ce.Reply("Usage: `accept-dm <request_id>`")
		return
	}
	reqID := strings.TrimSpace(ce.Args[0])
	if err := cli.acceptDMRequestAndReID(ce.Ctx, reqID); err != nil {
		ce.Reply("Failed to accept DM request `%s`: %v", reqID, err)
		return
	}
	ce.Reply("Accepted DM request `%s` and synced the DM conversation.", reqID)
}

func fnDenyDM(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if len(ce.Args) < 1 {
		ce.Reply("Usage: `deny-dm <request_id>`")
		return
	}
	reqID := strings.TrimSpace(ce.Args[0])
	if err := cli.mcp.DenyDMRequest(ce.Ctx, reqID); err != nil {
		ce.Reply("Failed to deny DM request `%s`: %v", reqID, err)
		return
	}
	ce.Reply("Denied DM request `%s`.", reqID)
}

func fnCallStatus(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if !cli.IsLoggedIn() {
		ce.Reply("mssgs MCP server is currently disconnected.")
		return
	}
	st, err := cli.mcp.GetCallStatus(ce.Ctx)
	if err != nil {
		ce.Reply("Failed to check call status: %v", err)
		return
	}
	if !st.InCall && !st.Ringing {
		ce.Reply("No active or ringing mssgs DM call.")
		return
	}
	if st.Ringing {
		ce.Reply("Incoming mssgs call ringing from **%s** (channel `%s`).", st.CallerName, st.ChannelGUID)
		return
	}
	ce.Reply("Active mssgs call in `%s` (duration: %ds, muted: %v).", st.ChannelGUID, st.Duration, st.Muted)
}

func fnStatus(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	acc := cli.account.Load()
	cli.mu.RLock()
	chCount := len(cli.channels)
	subCount := len(cli.subscribed)
	mcpURL := cli.Meta.MCPURL
	cli.mu.RUnlock()

	if !cli.IsLoggedIn() || acc == nil {
		ce.Reply("Status: **disconnected** (`%s`)", mcpURL)
		return
	}
	ce.Reply(
		"Status: **connected**\n- Account: **%s** (`@%s`, `%s`)\n- MCP endpoint: `%s`\n- Upload limit: `%.1f MB`\n- Exposed channels: `%d` (`%d` live-subscribed)",
		acc.Username, acc.Username, acc.UserGUID, mcpURL, float64(acc.UploadLimitBytes)/(1024*1024), chCount, subCount,
	)
}

func fnPin(ce *commands.Event) {
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	var arg string
	if len(ce.Args) > 0 {
		arg = strings.TrimSpace(ce.Args[0])
	}
	msgID := cli.resolveTargetMessageFromReplyOrArg(ce.Ctx, ce.Portal, ce.ReplyTo, arg)
	if msgID == "" {
		ce.Reply("Reply to a message with `$cmdprefix pin`, or pass a mssgs message ID: `$cmdprefix pin <message_id>`")
		return
	}
	channelGUID := string(ce.Portal.ID)
	if err := cli.mcp.PinMessage(ce.Ctx, channelGUID, msgID); err != nil {
		ce.Reply("Failed to pin message `%s`: %v", msgID, err)
		return
	}
	cli.syncPinnedMessages(ce.Ctx, channelGUID)
	ce.Reply("Pinned message `%s`.", msgID)
}

func fnUnpin(ce *commands.Event) {
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	var arg string
	if len(ce.Args) > 0 {
		arg = strings.TrimSpace(ce.Args[0])
	}
	msgID := cli.resolveTargetMessageFromReplyOrArg(ce.Ctx, ce.Portal, ce.ReplyTo, arg)
	if msgID == "" {
		ce.Reply("Reply to a message with `$cmdprefix unpin`, or pass a mssgs message ID: `$cmdprefix unpin <message_id>`")
		return
	}
	channelGUID := string(ce.Portal.ID)
	if err := cli.mcp.UnpinMessage(ce.Ctx, channelGUID, msgID); err != nil {
		ce.Reply("Failed to unpin message `%s`: %v", msgID, err)
		return
	}
	cli.syncPinnedMessages(ce.Ctx, channelGUID)
	ce.Reply("Unpinned message `%s`.", msgID)
}

func fnPins(ce *commands.Event) {
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	channelGUID := string(ce.Portal.ID)
	pins, err := cli.mcp.ListPinnedMessages(ce.Ctx, channelGUID)
	if err != nil {
		ce.Reply("Failed to list pinned messages: %v", err)
		return
	}
	cli.syncPinnedMessages(ce.Ctx, channelGUID)
	if len(pins) == 0 {
		ce.Reply("No pinned messages in this channel.")
		return
	}
	var lines []string
	for _, m := range pins {
		snippet := strings.ReplaceAll(m.Content, "\n", " ")
		if len(snippet) > 120 {
			snippet = snippet[:120] + "…"
		}
		lines = append(lines, fmt.Sprintf("- **%s**: %s (`%s`)", m.EffectiveAuthorName(), snippet, m.EffectiveID()))
	}
	ce.Reply("Pinned messages (%d):\n%s", len(pins), strings.Join(lines, "\n"))
}

func fnStories(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	users, err := cli.mcp.ListStoryUsers(ce.Ctx)
	if err != nil {
		ce.Reply("Failed to list stories: %v", err)
		return
	}
	if len(ce.Args) == 0 {
		if len(users) == 0 {
			ce.Reply("No unseen mssgs stories right now.")
			return
		}
		var lines []string
		for _, u := range users {
			name := u.DisplayName
			if name == "" {
				name = u.Username
			}
			lines = append(lines, fmt.Sprintf("- **%s** (`@%s`, `%s`)", name, u.Username, u.UserGUID))
		}
		ce.Reply("Unseen mssgs stories (%d):\n%s\n\nRun `stories <username>` to view links.", len(users), strings.Join(lines, "\n"))
		return
	}
	target := strings.TrimPrefix(strings.TrimSpace(ce.Args[0]), "@")
	targetGUID := target
	for _, u := range users {
		if strings.EqualFold(u.Username, target) || strings.EqualFold(u.DisplayName, target) || u.UserGUID == target {
			targetGUID = u.UserGUID
			break
		}
	}
	items, err := cli.mcp.ViewStory(ce.Ctx, targetGUID, false)
	if err != nil {
		ce.Reply("Failed to view stories for `%s`: %v", target, err)
		return
	}
	if len(items) == 0 {
		ce.Reply("No active stories found for `%s`.", target)
		return
	}
	var lines []string
	for i, it := range items {
		link := cli.resolveAssetURL(it.EffectiveURL())
		line := fmt.Sprintf("%d. [%s](%s)", i+1, firstNonEmpty(it.Type, "story"), link)
		if it.Caption != "" {
			line += " — " + it.Caption
		}
		lines = append(lines, line)
	}
	ce.Reply("Active stories (%d):\n%s", len(items), strings.Join(lines, "\n"))
}

func fnSearch(ce *commands.Event) {
	if ce.Portal == nil && !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	query := strings.TrimSpace(strings.Join(ce.Args, " "))
	if len(query) < 2 {
		ce.Reply("Usage: `search <query>` (at least 2 characters; searches exposed community server channels)")
		return
	}
	var channelGUID, serverGUID string
	if ce.Portal != nil {
		if meta, _ := ce.Portal.Metadata.(*PortalMetadata); meta != nil && meta.ChannelType != "dm" {
			channelGUID = string(ce.Portal.ID)
			serverGUID = meta.ServerGUID
		}
	}
	hits, err := cli.mcp.SearchMessages(ce.Ctx, query, serverGUID, channelGUID, 10)
	if err != nil {
		ce.Reply("Search failed: %v", err)
		return
	}
	if len(hits) == 0 {
		ce.Reply("No matches for %q.", query)
		return
	}
	var lines []string
	for _, h := range hits {
		text := firstNonEmpty(h.Snippet, h.Content)
		if len(text) > 140 {
			text = text[:140] + "…"
		}
		lines = append(lines, fmt.Sprintf("- **#%s** — **%s**: %s (`%s`)", h.ChannelName, h.Author, text, firstNonEmpty(h.MessageID, h.ID)))
	}
	ce.Reply("Search results for %q (%d):\n%s", query, len(hits), strings.Join(lines, "\n"))
}

func fnMentions(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	mentions, err := cli.mcp.ListMentions(ce.Ctx)
	if err != nil {
		ce.Reply("Failed to list mentions: %v", err)
		return
	}
	if len(mentions) == 0 {
		ce.Reply("No recent @mentions across exposed channels.")
		return
	}
	var lines []string
	limit := len(mentions)
	if limit > 15 {
		limit = 15
	}
	for _, m := range mentions[:limit] {
		body := strings.ReplaceAll(m.Message.Content, "\n", " ")
		if len(body) > 120 {
			body = body[:120] + "…"
		}
		lines = append(lines, fmt.Sprintf("- **#%s** (%s) — **%s**: %s", m.ChannelName, m.ServerName, m.Message.EffectiveAuthorName(), body))
	}
	ce.Reply("Recent @mentions (%d):\n%s", len(mentions), strings.Join(lines, "\n"))
}

func fnEmojiPacks(ce *commands.Event) {
	if !requireManagementRoom(ce) {
		return
	}
	cli, ok := getClient(ce)
	if !ok || !cli.IsLoggedIn() {
		return
	}
	packs, err := cli.ListImagePacks(ce.Ctx)
	if err != nil {
		ce.Reply("Failed to list emoji/sticker packs: %v", err)
		return
	}
	if len(packs) == 0 {
		ce.Reply("No mssgs sticker or server custom emoji packs found.")
		return
	}
	var lines []string
	for _, p := range packs {
		packURL := ""
		if p.BridgedPack != nil {
			packURL = p.BridgedPack.URL
		}
		lines = append(lines, fmt.Sprintf("- **%s** (`%s`)", p.DisplayName, packURL))
	}
	ce.Reply("Available mssgs image packs (%d):\n%s", len(packs), strings.Join(lines, "\n"))
}
