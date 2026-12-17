package connector

import (
	"context"
	"fmt"
	"strings"

	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

const LoginFlowMCPToken = "mcp-token"

type MCPLogin struct {
	User *bridgev2.User
	Main *MssgsConnector
}

var (
	_ bridgev2.LoginProcess          = (*MCPLogin)(nil)
	_ bridgev2.LoginProcessUserInput = (*MCPLogin)(nil)
)

func (l *MCPLogin) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       "gs.mss.mcp.token",
		Instructions: l10n.Unlocalized("Enter your local mssgs MCP Bearer token (from mssgs desktop Settings -> MCP), or an absolute path to a file containing the token."),
		UserInputParams: &bridgev2.LoginUserInputParams{
			Fields: []bridgev2.LoginInputDataField{
				{
					Type:        bridgev2.LoginInputFieldTypeToken,
					ID:          "token",
					Name:        l10n.Unlocalized("MCP Bearer Token (or token file path)"),
					Description: l10n.Unlocalized("Paste the Bearer token or a local file path such as ~/.config/mssgs-beeper/mcp.token"),
				},
				{
					Type:         bridgev2.LoginInputFieldTypeURL,
					ID:           "mcp_url",
					Name:         l10n.Unlocalized("MCP Server URL"),
					DefaultValue: l.Main.Config.DefaultMCPURL,
					Optional:     true,
				},
			},
		},
	}, nil
}

func (l *MCPLogin) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	rawToken := strings.TrimSpace(input["token"])
	rawToken = strings.TrimPrefix(rawToken, "Bearer ")
	rawToken = strings.TrimSpace(rawToken)
	if rawToken == "" {
		return nil, fmt.Errorf("token is required")
	}

	mcpURL := strings.TrimSpace(input["mcp_url"])
	if mcpURL == "" {
		mcpURL = l.Main.Config.DefaultMCPURL
	}
	validatedURL, err := ValidateMCPURL(mcpURL, l.Main.Config.AllowedMCPHosts)
	if err != nil {
		return nil, err
	}

	meta := &UserLoginMetadata{
		MCPURL: validatedURL,
	}

	resolvedPath := expandHomePath(rawToken)
	if strings.HasPrefix(resolvedPath, "/") {
		validFile, err := ValidateTokenFile(resolvedPath, l.Main.Config.AllowedTokenDirs)
		if err != nil {
			return nil, fmt.Errorf("invalid token_file path: %w", err)
		}
		meta.TokenFile = validFile
	} else {
		meta.Token = rawToken
	}

	token, err := meta.ResolveToken(l.Main.Config.AllowedTokenDirs)
	if err != nil {
		return nil, fmt.Errorf("failed to read token: %w", err)
	}

	cli := mcpclient.New(validatedURL, token)
	_ = cli.Initialize(ctx)
	acc, err := cli.GetAccount(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to mssgs MCP at %s: %w", mcpURL, err)
	}

	meta.UserGUID = acc.UserGUID
	meta.Username = acc.Username

	remoteName := acc.DisplayName
	if remoteName == "" {
		remoteName = acc.Username
	}

	ul, err := l.User.NewLogin(ctx, &database.UserLogin{
		ID:         networkid.UserLoginID(acc.UserGUID),
		RemoteName: remoteName,
		RemoteProfile: status.RemoteProfile{
			Username: acc.Username,
			Name:     remoteName,
		},
		Metadata: meta,
	}, &bridgev2.NewLoginParams{
		DeleteOnConflict: true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to save login: %w", err)
	}

	ul.Client.Connect(ul.Log.WithContext(l.Main.br.BackgroundCtx))

	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeComplete,
		StepID:       "gs.mss.mcp.complete",
		Instructions: l10n.Unlocalized(fmt.Sprintf("Successfully logged in to mssgs as %s (%s)", remoteName, acc.Username)),
		CompleteParams: &bridgev2.LoginCompleteParams{
			UserLoginID: ul.ID,
			UserLogin:   ul,
		},
	}, nil
}

func (l *MCPLogin) Cancel() {}
