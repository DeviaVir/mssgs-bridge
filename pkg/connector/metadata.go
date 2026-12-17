package connector

import (
	"os"
	"path/filepath"
	"strings"
)

type UserLoginMetadata struct {
	MCPURL    string `json:"mcp_url"`
	Token     string `json:"token,omitempty"`
	TokenFile string `json:"token_file,omitempty"`
	UserGUID  string `json:"user_guid"`
	Username  string `json:"username"`
}

func (m *UserLoginMetadata) ResolveToken() (string, error) {
	if m.TokenFile != "" {
		path := m.TokenFile
		if strings.HasPrefix(path, "~/") {
			if home, err := os.UserHomeDir(); err == nil {
				path = filepath.Join(home, path[2:])
			}
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(b)), nil
	}
	return strings.TrimSpace(m.Token), nil
}

type PortalMetadata struct {
	ChannelType   string `json:"channel_type,omitempty"`
	ServerName    string `json:"server_name,omitempty"`
	ServerGUID    string `json:"server_guid,omitempty"`
	OtherUserGUID string `json:"other_user_guid,omitempty"`
	ChannelName   string `json:"channel_name,omitempty"`
	DMRequestID   string `json:"dm_request_id,omitempty"`
}

type GhostMetadata struct {
	Username  string `json:"username,omitempty"`
	AvatarURL string `json:"avatar_url,omitempty"`
}

type MessageMetadata struct {
	CMS             int64 `json:"cms,omitempty"`
	IsOneView       bool  `json:"is_one_view,omitempty"`
	OneViewOpened   bool  `json:"one_view_opened,omitempty"`
}
