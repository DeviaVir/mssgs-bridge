package connector

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

type UserLoginMetadata struct {
	MCPURL    string `json:"mcp_url"`
	Token     string `json:"token,omitempty"`
	TokenFile string `json:"token_file,omitempty"`
	UserGUID  string `json:"user_guid"`
	Username  string `json:"username"`
}

func defaultAllowedTokenDirs() []string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return nil
	}
	return []string{
		filepath.Join(home, ".config", "mssgs-beeper"),
	}
}

func expandHomePath(p string) string {
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

// ValidateMCPURL enforces that the configured MCP URL uses http/https and targets an allowlisted host.
func ValidateMCPURL(rawURL string, allowedHosts []string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", fmt.Errorf("invalid MCP URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("MCP URL scheme must be http or https, got %q", parsed.Scheme)
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return "", fmt.Errorf("MCP URL missing hostname")
	}
	if len(allowedHosts) == 0 {
		allowedHosts = []string{"127.0.0.1", "localhost", "::1"}
	}
	allowed := false
	for _, h := range allowedHosts {
		if strings.EqualFold(strings.TrimSpace(h), host) {
			allowed = true
			break
		}
	}
	if !allowed {
		return "", fmt.Errorf("MCP host %q is not in allowed_mcp_hosts %v", host, allowedHosts)
	}
	return parsed.String(), nil
}

// ValidateTokenFile ensures a token file path resolves to a regular file inside an approved directory.
func ValidateTokenFile(rawPath string, allowedDirs []string) (string, error) {
	expanded := expandHomePath(strings.TrimSpace(rawPath))
	absPath, err := filepath.Abs(expanded)
	if err != nil {
		return "", fmt.Errorf("invalid token file path: %w", err)
	}
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return "", fmt.Errorf("cannot resolve token file: %w", err)
	}
	info, err := os.Stat(realPath)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("token file must be a regular file")
	}
	if len(allowedDirs) == 0 {
		allowedDirs = defaultAllowedTokenDirs()
	}
	for _, dir := range allowedDirs {
		dirExpanded := expandHomePath(strings.TrimSpace(dir))
		if dirExpanded == "" {
			continue
		}
		dirReal, err := filepath.EvalSymlinks(dirExpanded)
		if err != nil {
			dirReal, _ = filepath.Abs(dirExpanded)
		}
		rel, err := filepath.Rel(dirReal, realPath)
		if err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return realPath, nil
		}
	}
	return "", fmt.Errorf("token file %q is outside allowed_token_dirs %v", realPath, allowedDirs)
}

func (m *UserLoginMetadata) ResolveToken(allowedDirs ...[]string) (string, error) {
	if m.TokenFile != "" {
		var dirs []string
		if len(allowedDirs) > 0 {
			dirs = slices.Clone(allowedDirs[0])
		}
		validPath, err := ValidateTokenFile(m.TokenFile, dirs)
		if err != nil {
			return "", err
		}
		b, err := os.ReadFile(validPath)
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
	CMS           int64  `json:"cms,omitempty"`
	ContentHash   string `json:"content_hash,omitempty"`
	IsOneView     bool   `json:"is_one_view,omitempty"`
	OneViewOpened bool   `json:"one_view_opened,omitempty"`
	Disappearing  bool   `json:"disappearing,omitempty"`
}
