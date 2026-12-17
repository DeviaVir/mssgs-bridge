package connector

import (
	"go.mau.fi/util/configupgrade"
)

const ExampleConfig = `# Default local mssgs desktop app MCP endpoint.
default_mcp_url: http://127.0.0.1:7444/mcp
# Base URL used to resolve relative /static/... avatar and attachment paths.
asset_base_url: https://app.mss.gs
# Safety-net poll interval in seconds for newly exposed channels, stamps, mutes, blocks, and DM requests.
poll_interval_seconds: 15
# Maximum number of recent messages to fetch per channel on initial backfill (max 200).
backfill_limit: 50
# Optional mxc:// URI for the network brand icon. Leave empty to auto-upload the embedded mssgs icon.
network_icon_mxc: ""
# Create parent Matrix Spaces for community servers when bridging server channels.
create_server_spaces: true
# Include the community server name in bridged channel room names (e.g. "#general (My Server)") so channels stay distinguishable in Beeper's unified inbox.
include_server_in_channel_name: true
# Surface open incoming mssgs DM requests as Beeper message request portals.
bridge_dm_requests: true
# Post a notice into the DM portal when an incoming mssgs voice call rings.
bridge_call_notifications: true
# Sync active chat-open viewing indicator to mssgs DMs (enter_dm_chat / leave_dm_chat).
sync_viewing_chat: true
# Sync mssgs pinned messages to Matrix m.room.pinned_events.
sync_pins: true
# Bridge the content of disappearing mssgs messages. When false, a notice to open them in mssgs is bridged instead.
bridge_disappearing_messages: false
# Allowed hostnames for local MCP URLs submitted via login (prevents SSRF).
allowed_mcp_hosts:
  - 127.0.0.1
  - localhost
  - "::1"
# Allowed parent directories for token_file paths submitted via login (defaults to ~/.config/mssgs-beeper when empty).
allowed_token_dirs: []
`

type Config struct {
	DefaultMCPURL           string `yaml:"default_mcp_url"`
	AssetBaseURL            string `yaml:"asset_base_url"`
	PollIntervalSeconds     int    `yaml:"poll_interval_seconds"`
	BackfillLimit           int    `yaml:"backfill_limit"`
	NetworkIconMXC          string `yaml:"network_icon_mxc"`
	CreateServerSpaces         *bool  `yaml:"create_server_spaces"`
	IncludeServerInChannelName *bool  `yaml:"include_server_in_channel_name"`
	BridgeDMRequests           *bool  `yaml:"bridge_dm_requests"`
	BridgeCallNotifications    *bool  `yaml:"bridge_call_notifications"`
	SyncViewingChat            *bool    `yaml:"sync_viewing_chat"`
	SyncPins                   *bool    `yaml:"sync_pins"`
	BridgeDisappearingMessages *bool    `yaml:"bridge_disappearing_messages"`
	AllowedMCPHosts            []string `yaml:"allowed_mcp_hosts"`
	AllowedTokenDirs           []string `yaml:"allowed_token_dirs"`
}

func boolDefault(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

func (c *Config) WantServerSpaces() bool        { return boolDefault(c.CreateServerSpaces, true) }
func (c *Config) WantServerInChannelName() bool { return boolDefault(c.IncludeServerInChannelName, true) }
func (c *Config) WantDMRequests() bool          { return boolDefault(c.BridgeDMRequests, true) }
func (c *Config) WantCallNotifications() bool   { return boolDefault(c.BridgeCallNotifications, true) }
func (c *Config) WantSyncViewingChat() bool     { return boolDefault(c.SyncViewingChat, true) }
func (c *Config) WantSyncPins() bool            { return boolDefault(c.SyncPins, true) }
func (c *Config) WantDisappearingMessages() bool {
	return boolDefault(c.BridgeDisappearingMessages, false)
}

func (c *Config) ApplyDefaults() {
	if c.DefaultMCPURL == "" {
		c.DefaultMCPURL = "http://127.0.0.1:7444/mcp"
	}
	if c.AssetBaseURL == "" {
		c.AssetBaseURL = "https://app.mss.gs"
	}
	if c.PollIntervalSeconds <= 0 {
		c.PollIntervalSeconds = 15
	}
	if c.BackfillLimit <= 0 {
		c.BackfillLimit = 50
	}
	if c.BackfillLimit > 200 {
		c.BackfillLimit = 200
	}
	if len(c.AllowedMCPHosts) == 0 {
		c.AllowedMCPHosts = []string{"127.0.0.1", "localhost", "::1"}
	}
}

func upgradeConfig(helper configupgrade.Helper) {
	helper.Copy(configupgrade.Str, "default_mcp_url")
	helper.Copy(configupgrade.Str, "asset_base_url")
	helper.Copy(configupgrade.Int, "poll_interval_seconds")
	helper.Copy(configupgrade.Int, "backfill_limit")
	helper.Copy(configupgrade.Str, "network_icon_mxc")
	helper.Copy(configupgrade.Bool, "create_server_spaces")
	helper.Copy(configupgrade.Bool, "include_server_in_channel_name")
	helper.Copy(configupgrade.Bool, "bridge_dm_requests")
	helper.Copy(configupgrade.Bool, "bridge_call_notifications")
	helper.Copy(configupgrade.Bool, "sync_viewing_chat")
	helper.Copy(configupgrade.Bool, "sync_pins")
	helper.Copy(configupgrade.Bool, "bridge_disappearing_messages")
	helper.Copy(configupgrade.List, "allowed_mcp_hosts")
	helper.Copy(configupgrade.List, "allowed_token_dirs")
}
