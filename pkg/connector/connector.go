package connector

import (
	"context"
	_ "embed"
	"fmt"
	"strings"
	"sync"

	"go.mau.fi/util/configupgrade"
	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

//go:embed mssgs-icon.png
var embeddedMssgsIcon []byte

const (
	PortalPrefixServer    = "server:"
	PortalPrefixDMRequest = "dmreq:"
)

type MssgsConnector struct {
	br     *bridgev2.Bridge
	Config Config

	iconMu  sync.RWMutex
	iconMXC id.ContentURIString
}

var (
	_ bridgev2.NetworkConnector                 = (*MssgsConnector)(nil)
	_ bridgev2.IdentifierValidatingNetwork      = (*MssgsConnector)(nil)
	_ bridgev2.PortalBridgeInfoFillingNetwork   = (*MssgsConnector)(nil)
)

func NewMssgsConnector() *MssgsConnector {
	return &MssgsConnector{}
}

func (m *MssgsConnector) Init(bridge *bridgev2.Bridge) {
	m.br = bridge
	m.Config.ApplyDefaults()
	if m.Config.NetworkIconMXC != "" {
		m.iconMXC = id.ContentURIString(m.Config.NetworkIconMXC)
	}
}

func (m *MssgsConnector) Start(ctx context.Context) error {
	m.Config.ApplyDefaults()
	if m.Config.NetworkIconMXC != "" {
		m.setIconMXC(id.ContentURIString(m.Config.NetworkIconMXC))
		return nil
	}
	if len(embeddedMssgsIcon) > 0 && m.br != nil && m.br.Bot != nil {
		uri, _, err := m.br.Bot.UploadMedia(ctx, "", embeddedMssgsIcon, "mssgs-icon.png", "image/png")
		if err != nil {
			m.br.Log.Warn().Err(err).Msg("Failed to upload embedded mssgs network icon")
		} else if uri != "" {
			m.setIconMXC(uri)
			m.br.Log.Info().Str("icon_mxc", string(uri)).Msg("Uploaded embedded mssgs network icon")
		}
	}
	return nil
}

func (m *MssgsConnector) setIconMXC(uri id.ContentURIString) {
	m.iconMu.Lock()
	m.iconMXC = uri
	m.iconMu.Unlock()
}

func (m *MssgsConnector) getIconMXC() id.ContentURIString {
	m.iconMu.RLock()
	defer m.iconMu.RUnlock()
	if m.iconMXC != "" {
		return m.iconMXC
	}
	return id.ContentURIString(m.Config.NetworkIconMXC)
}

func (m *MssgsConnector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{
		DisplayName:          "mssgs",
		NetworkURL:           "https://mss.gs",
		NetworkIcon:          m.getIconMXC(),
		NetworkID:            "mssgs",
		BeeperBridgeType:     "github.com/DeviaVir/mssgs-bridge",
		DefaultPort:          29339,
		DefaultCommandPrefix: "!mssgs",
	}
}

func (m *MssgsConnector) FillPortalBridgeInfo(portal *bridgev2.Portal, content *event.BridgeEventContent) {
	if icon := m.getIconMXC(); icon != "" && content.Protocol.AvatarURL == "" {
		content.Protocol.AvatarURL = icon
	}
	meta, _ := portal.Metadata.(*PortalMetadata)
	if meta != nil && meta.ServerName != "" && meta.ChannelType != "dm" {
		if content.Network == nil {
			content.Network = &event.BridgeInfoSection{
				ID:          meta.ServerGUID,
				DisplayName: meta.ServerName,
			}
		}
	}
}

func (m *MssgsConnector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Portal: func() any {
			return &PortalMetadata{}
		},
		Ghost: func() any {
			return &GhostMetadata{}
		},
		Message: func() any {
			return &MessageMetadata{}
		},
		UserLogin: func() any {
			return &UserLoginMetadata{}
		},
	}
}

func (m *MssgsConnector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{
		DeleteAllParts: true,
		Provisioning: bridgev2.ProvisioningCapabilities{
			ResolveIdentifier: bridgev2.ResolveIdentifierCapabilities{
				CreateDM:       true,
				LookupUsername: true,
				ContactList:    true,
				Search:         true,
			},
			ImagePackImport: true,
		},
	}
}

func (m *MssgsConnector) GetConfig() (example string, data any, upgrader configupgrade.Upgrader) {
	return ExampleConfig, &m.Config, configupgrade.SimpleUpgrader(upgradeConfig)
}

func (m *MssgsConnector) GetBridgeInfoVersion() (info, capabilities int) {
	return 3, 3
}

func (m *MssgsConnector) ValidateUserID(id networkid.UserID) bool {
	s := strings.TrimSpace(string(id))
	return len(s) >= 8 && !strings.ContainsAny(s, " /:@")
}

func (m *MssgsConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	meta, ok := login.Metadata.(*UserLoginMetadata)
	if !ok || meta == nil {
		return fmt.Errorf("invalid mssgs user login metadata")
	}
	login.Client = NewMssgsClient(m, login, meta)
	return nil
}

func (m *MssgsConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{
		{
			ID:          LoginFlowMCPToken,
			Name:        l10n.Unlocalized("Local MCP Token"),
			Description: l10n.Unlocalized("Connect using a Bearer token from mssgs desktop Settings -> MCP."),
		},
	}
}

func (m *MssgsConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	switch flowID {
	case LoginFlowMCPToken:
		return &MCPLogin{
			User: user,
			Main: m,
		}, nil
	default:
		return nil, fmt.Errorf("unknown login flow %q", flowID)
	}
}
