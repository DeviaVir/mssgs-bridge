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
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	if len(ce.Args) < 1 {
		ce.Reply("Usage: `accept-dm <request_id>`")
		return
	}
	reqID := strings.TrimSpace(ce.Args[0])
	if err := cli.mcp.AcceptDMRequest(ce.Ctx, reqID); err != nil {
		ce.Reply("Failed to accept DM request `%s`: %v", reqID, err)
		return
	}
	go cli.syncAll(ce.Bridge.BackgroundCtx, false)
	ce.Reply("Accepted DM request `%s`. Syncing new DM conversation.", reqID)
}

func fnDenyDM(ce *commands.Event) {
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
	cli, ok := getClient(ce)
	if !ok {
		return
	}
	cli.mu.RLock()
	acc := cli.account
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
