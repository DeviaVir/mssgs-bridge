package mcpclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// Client communicates with the local mssgs desktop app MCP server (HTTP JSON-RPC + SSE).
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
	sseClient  *http.Client
	nextID     atomic.Int64
}

func New(baseURL, token string) *Client {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		baseURL = "http://127.0.0.1:7444/mcp"
	}
	noRedirect := func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{
		baseURL: baseURL,
		token:   strings.TrimSpace(token),
		httpClient: &http.Client{
			Timeout:       30 * time.Second,
			CheckRedirect: noRedirect,
		},
		sseClient: &http.Client{
			Timeout:       0, // long-lived SSE stream
			CheckRedirect: noRedirect,
		},
	}
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("mcp rpc error %d: %s", e.Code, e.Message)
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcNotification struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type toolCallResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	IsError bool `json:"isError"`
}

func (c *Client) callRPC(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	bodyBytes, err := json.Marshal(rpcRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("mcp HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	rpcResp, err := decodeRPCResponse(raw, id)
	if err != nil {
		return nil, err
	}
	if rpcResp.Error != nil {
		return nil, rpcResp.Error
	}
	return rpcResp.Result, nil
}

func decodeRPCResponse(raw []byte, expectedID int64) (*rpcResponse, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var resp rpcResponse
		if err := json.Unmarshal(trimmed, &resp); err != nil {
			return nil, fmt.Errorf("failed to decode mcp rpc response: %w (body: %s)", err, truncate(string(raw), 240))
		}
		if expectedID != 0 && resp.ID != 0 && resp.ID != expectedID {
			return nil, fmt.Errorf("mcp rpc response id mismatch: got %d, want %d", resp.ID, expectedID)
		}
		return &resp, nil
	}

	// Multiline SSE framing with bounded 4 MiB scanner buffer and JSON-RPC ID matching.
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var dataLines []string
	var fallback *rpcResponse
	checkEvent := func() *rpcResponse {
		if len(dataLines) == 0 {
			return nil
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		var resp rpcResponse
		if err := json.Unmarshal([]byte(payload), &resp); err != nil {
			return nil
		}
		if resp.ID == expectedID && expectedID != 0 {
			return &resp
		}
		if resp.ID != 0 || resp.Error != nil || len(resp.Result) > 0 {
			copyResp := resp
			fallback = &copyResp
		}
		return nil
	}
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if matched := checkEvent(); matched != nil {
				return matched, nil
			}
			continue
		}
		if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	if matched := checkEvent(); matched != nil {
		return matched, nil
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("failed to scan sse rpc response: %w", err)
	}
	if fallback != nil {
		return fallback, nil
	}
	return nil, fmt.Errorf("no matching JSON-RPC response in body: %s", truncate(string(raw), 240))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func (c *Client) Initialize(ctx context.Context) error {
	_, err := c.callRPC(ctx, "initialize", map[string]any{
		"protocolVersion": "2025-06-18",
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "mssgs-bridge",
			"version": "0.3.1",
		},
	})
	return err
}

func (c *Client) CallToolRaw(ctx context.Context, name string, args map[string]any) (json.RawMessage, error) {
	if args == nil {
		args = map[string]any{}
	}
	resRaw, err := c.callRPC(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if err != nil {
		return nil, err
	}
	var res toolCallResult
	if err := json.Unmarshal(resRaw, &res); err != nil {
		return nil, fmt.Errorf("failed to decode tool result for %s: %w", name, err)
	}
	var text string
	for _, item := range res.Content {
		if item.Type == "text" {
			text = item.Text
			break
		}
	}
	if res.IsError {
		if text == "" {
			text = string(resRaw)
		}
		return nil, fmt.Errorf("mssgs tool %s failed: %s", name, strings.TrimSpace(text))
	}
	if text == "" {
		return json.RawMessage("{}"), nil
	}
	return json.RawMessage(text), nil
}

func (c *Client) CallTool(ctx context.Context, name string, args map[string]any, out any) error {
	raw, err := c.CallToolRaw(ctx, name, args)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("failed to unmarshal %s result: %w (raw: %s)", name, err, truncate(string(raw), 240))
	}
	return nil
}

// --- Account, channels, friends, profiles ---

type Account struct {
	UserGUID         string `json:"user_guid"`
	Username         string `json:"username"`
	DisplayName      string `json:"display_name"`
	AvatarURL        string `json:"avatar_url"`
	IsBot            bool   `json:"is_bot"`
	IsStaff          bool   `json:"is_staff"`
	IsModerator      bool   `json:"is_moderator"`
	IsPremium        bool   `json:"is_premium"`
	IsVerified       bool   `json:"is_verified"`
	UploadLimitBytes int64  `json:"upload_limit_bytes"`
}

func (c *Client) GetAccount(ctx context.Context) (*Account, error) {
	var resp struct {
		Account Account `json:"account"`
	}
	if err := c.CallTool(ctx, "get_account", nil, &resp); err != nil {
		return nil, err
	}
	if resp.Account.UserGUID == "" {
		return nil, errors.New("get_account returned empty user_guid")
	}
	return &resp.Account, nil
}

type Channel struct {
	ChannelGUID string `json:"channel_guid"`
	Name        string `json:"name"`
	ServerName  string `json:"server_name"`
	ServerGUID  string `json:"server_guid,omitempty"`
	Type        string `json:"type"` // "dm", "text", etc.
}

func (c *Client) ListChannels(ctx context.Context) ([]Channel, error) {
	var resp struct {
		Channels []Channel `json:"channels"`
	}
	if err := c.CallTool(ctx, "list_channels", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Channels, nil
}

type Friend struct {
	UserGUID    string `json:"user_guid"`
	Username    string `json:"username"`
	DisplayName string `json:"display_name,omitempty"`
}

func (c *Client) ListFriends(ctx context.Context) ([]Friend, error) {
	var resp struct {
		Friends []Friend `json:"friends"`
	}
	if err := c.CallTool(ctx, "list_friends", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Friends, nil
}

type Profile struct {
	UserGUID    string `json:"user_guid"`
	Username    string `json:"username"`
	DisplayName string `json:"display_name"`
	AvatarURL   string `json:"avatar_url"`
	Bio         string `json:"bio"`
	IsBot       bool   `json:"is_bot"`
	IsVerified  bool   `json:"is_verified"`
	IsStaff     bool   `json:"is_staff"`
}

func (c *Client) GetProfile(ctx context.Context, userGUID string) (*Profile, error) {
	var resp struct {
		Profile Profile `json:"profile"`
	}
	if err := c.CallTool(ctx, "get_profile", map[string]any{"user_guid": userGUID}, &resp); err != nil {
		return nil, err
	}
	return &resp.Profile, nil
}

type ChannelStamp struct {
	Timestamp          int64  `json:"timestamp"`
	ConfirmedTimestamp int64  `json:"confirmed_timestamp"`
	ServerGUID         string `json:"server_guid"`
	IsDM               bool   `json:"is_dm"`
	MentionCount       int    `json:"mention_count"`
	UnreadCount        int    `json:"unread_count"`
}

func (c *Client) GetChannelStamp(ctx context.Context, channelGUID string) (*ChannelStamp, error) {
	var resp struct {
		ChannelGUID string       `json:"channel_guid"`
		Stamp       ChannelStamp `json:"stamp"`
	}
	if err := c.CallTool(ctx, "get_channel_stamp", map[string]any{"channel_guid": channelGUID}, &resp); err != nil {
		return nil, err
	}
	return &resp.Stamp, nil
}

type PresenceUser struct {
	MemberGUID   string `json:"member_guid"`
	UserGUID     string `json:"user_guid"`
	Username     string `json:"username"`
	DisplayName  string `json:"display_name"`
	Name         string `json:"name"`
	Status       string `json:"status"`
	LastActivity int64  `json:"last_activity"`
	IsBot        bool   `json:"is_bot"`
}

func (c *Client) GetPresence(ctx context.Context, channelGUID string) ([]PresenceUser, error) {
	raw, err := c.CallToolRaw(ctx, "get_presence", map[string]any{"channel_guid": channelGUID})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Members []PresenceUser `json:"members"`
		Users   []PresenceUser `json:"users"`
		Present []PresenceUser `json:"present"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	if len(resp.Members) > 0 {
		return resp.Members, nil
	}
	if len(resp.Users) > 0 {
		return resp.Users, nil
	}
	return resp.Present, nil
}

type ManageableServer struct {
	ServerGUID string `json:"server_guid"`
	Name       string `json:"name"`
	Owner      bool   `json:"owner"`
	Icon       string `json:"icon"`
}

func (c *Client) ListManageableServers(ctx context.Context) ([]ManageableServer, error) {
	var resp struct {
		Servers []ManageableServer `json:"servers"`
	}
	if err := c.CallTool(ctx, "list_manageable_servers", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Servers, nil
}

func (c *Client) UpdateChannel(ctx context.Context, serverGUID, channelGUID, name string) error {
	return c.CallTool(ctx, "update_channel", map[string]any{
		"server_guid":  serverGUID,
		"channel_guid": channelGUID,
		"name":         name,
	}, nil)
}

func (c *Client) UpdateServer(ctx context.Context, serverGUID, name string) error {
	return c.CallTool(ctx, "update_server", map[string]any{
		"server_guid": serverGUID,
		"name":        name,
	}, nil)
}

func (c *Client) SetServerIcon(ctx context.Context, serverGUID, imageBase64 string) error {
	return c.CallTool(ctx, "set_server_icon", map[string]any{
		"server_guid":  serverGUID,
		"image_base64": imageBase64,
	}, nil)
}

type CustomEmoji struct {
	Name     string `json:"name"`
	URL      string `json:"url"`
	ImageURL string `json:"image_url"`
	ID       string `json:"id"`
	EmojiID  string `json:"emoji_guid"`
}

func (e CustomEmoji) EffectiveURL() string {
	return firstNonEmpty(e.URL, e.ImageURL)
}

func (c *Client) ListCustomEmojis(ctx context.Context, serverGUID string) ([]CustomEmoji, error) {
	raw, err := c.CallToolRaw(ctx, "list_custom_emojis", map[string]any{"server_guid": serverGUID})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Emojis []CustomEmoji `json:"emojis"`
		Emotes []CustomEmoji `json:"emotes"`
		Items  []CustomEmoji `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	if len(resp.Emojis) > 0 {
		return resp.Emojis, nil
	}
	if len(resp.Emotes) > 0 {
		return resp.Emotes, nil
	}
	return resp.Items, nil
}

type Sticker struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Title    string `json:"title"`
	FilePath string `json:"file_path"`
	Path     string `json:"path"`
	URL      string `json:"url"`
	MimeType string `json:"mime_type"`
}

func (s Sticker) EffectiveName() string {
	return firstNonEmpty(s.Name, s.Title, s.ID)
}

func (s Sticker) EffectivePath() string {
	return firstNonEmpty(s.FilePath, s.Path)
}

func (c *Client) ListStickers(ctx context.Context) ([]Sticker, error) {
	var resp struct {
		Stickers []Sticker `json:"stickers"`
	}
	if err := c.CallTool(ctx, "list_stickers", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Stickers, nil
}

func (c *Client) ListPinnedMessages(ctx context.Context, channelGUID string) ([]Message, error) {
	var resp struct {
		Messages []Message `json:"messages"`
		Pinned   []Message `json:"pinned"`
	}
	if err := c.CallTool(ctx, "list_pinned_messages", map[string]any{"channel_guid": channelGUID}, &resp); err != nil {
		return nil, err
	}
	if len(resp.Messages) > 0 {
		return resp.Messages, nil
	}
	return resp.Pinned, nil
}

func (c *Client) PinMessage(ctx context.Context, channelGUID, messageID string) error {
	return c.CallTool(ctx, "pin_message", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
	}, nil)
}

func (c *Client) UnpinMessage(ctx context.Context, channelGUID, messageID string) error {
	return c.CallTool(ctx, "unpin_message", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
	}, nil)
}

type StoryUser struct {
	UserGUID    string   `json:"user_guid"`
	Username    string   `json:"username"`
	DisplayName string   `json:"display_name"`
	ServerGUIDs []string `json:"server_guids"`
}

func (c *Client) ListStoryUsers(ctx context.Context) ([]StoryUser, error) {
	var resp struct {
		Users []StoryUser `json:"users"`
	}
	if err := c.CallTool(ctx, "list_story_users", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Users, nil
}

type StoryItem struct {
	ID        string `json:"id"`
	URL       string `json:"url"`
	MediaURL  string `json:"media_url"`
	Type      string `json:"type"`
	Caption   string `json:"caption"`
	CreatedAt int64  `json:"created_at"`
}

func (s StoryItem) EffectiveURL() string {
	return firstNonEmpty(s.MediaURL, s.URL)
}

func (c *Client) ViewStory(ctx context.Context, userGUID string, markSeen bool) ([]StoryItem, error) {
	var resp struct {
		Stories []StoryItem `json:"stories"`
		Items   []StoryItem `json:"items"`
	}
	if err := c.CallTool(ctx, "view_story", map[string]any{
		"user_guid": userGUID,
		"mark_seen": markSeen,
	}, &resp); err != nil {
		return nil, err
	}
	if len(resp.Stories) > 0 {
		return resp.Stories, nil
	}
	return resp.Items, nil
}

type SearchHit struct {
	MessageID   string `json:"message_id"`
	ID          string `json:"id"`
	ChannelGUID string `json:"channel_guid"`
	ChannelName string `json:"channel_name"`
	Author      string `json:"author"`
	Snippet     string `json:"snippet"`
	Content     string `json:"content"`
	CMS         int64  `json:"cms"`
}

func (c *Client) SearchMessages(ctx context.Context, query, serverGUID, channelGUID string, limit int) ([]SearchHit, error) {
	args := map[string]any{"query": query}
	if serverGUID != "" {
		args["server_guid"] = serverGUID
	}
	if channelGUID != "" {
		args["channel_guid"] = channelGUID
	}
	if limit > 0 {
		args["limit"] = limit
	}
	var resp struct {
		Hits    []SearchHit `json:"hits"`
		Results []SearchHit `json:"results"`
	}
	if err := c.CallTool(ctx, "search_messages", args, &resp); err != nil {
		return nil, err
	}
	if len(resp.Hits) > 0 {
		return resp.Hits, nil
	}
	return resp.Results, nil
}

type MentionEntry struct {
	ChannelGUID string  `json:"channel_guid"`
	ChannelName string  `json:"channel_name"`
	ServerName  string  `json:"server_name"`
	Message     Message `json:"message"`
}

func (c *Client) ListMentions(ctx context.Context) ([]MentionEntry, error) {
	var resp struct {
		Mentions []MentionEntry `json:"mentions"`
	}
	if err := c.CallTool(ctx, "list_mentions", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Mentions, nil
}

// --- Mutes, blocks, DM requests, calls ---

type MutedEntry struct {
	ChannelGUID string `json:"channel_guid"`
	ServerGUID  string `json:"server_guid"`
	MutedUntil  int64  `json:"muted_until"` // ms or 0/negative for forever
	Until       int64  `json:"until"`
	Indefinite  bool   `json:"indefinite"`
}

func (m MutedEntry) EffectiveUntilMs() int64 {
	if m.MutedUntil != 0 {
		return m.MutedUntil
	}
	return m.Until
}

type MutesResponse struct {
	MutedChannels []MutedEntry `json:"muted_channels"`
	MutedServers  []MutedEntry `json:"muted_servers"`
}

func (c *Client) ListMutes(ctx context.Context) (*MutesResponse, error) {
	var resp MutesResponse
	if err := c.CallTool(ctx, "list_mutes", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) MuteChannel(ctx context.Context, channelGUID string, minutes int) error {
	args := map[string]any{"channel_guid": channelGUID}
	if minutes > 0 {
		args["minutes"] = minutes
	}
	return c.CallTool(ctx, "mute_channel", args, nil)
}

func (c *Client) UnmuteChannel(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "unmute_channel", map[string]any{"channel_guid": channelGUID}, nil)
}

type BlockedUser struct {
	UserGUID string `json:"user_guid"`
	Username string `json:"username"`
}

func (c *Client) ListBlocked(ctx context.Context) ([]BlockedUser, error) {
	raw, err := c.CallToolRaw(ctx, "list_blocked", nil)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Blocked []json.RawMessage `json:"blocked"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, err
	}
	out := make([]BlockedUser, 0, len(resp.Blocked))
	for _, item := range resp.Blocked {
		trimmed := bytes.TrimSpace(item)
		if len(trimmed) > 0 && trimmed[0] == '"' {
			var uid string
			if json.Unmarshal(trimmed, &uid) == nil && uid != "" {
				out = append(out, BlockedUser{UserGUID: uid})
			}
			continue
		}
		var u BlockedUser
		if json.Unmarshal(trimmed, &u) == nil && u.UserGUID != "" {
			out = append(out, u)
		}
	}
	return out, nil
}

func (c *Client) BlockUser(ctx context.Context, userGUID string) error {
	return c.CallTool(ctx, "block_user", map[string]any{"user_guid": userGUID}, nil)
}

func (c *Client) UnblockUser(ctx context.Context, userGUID string) error {
	return c.CallTool(ctx, "unblock_user", map[string]any{"user_guid": userGUID}, nil)
}

type DMRequest struct {
	RequestID   string `json:"request_id"`
	ID          string `json:"id"`
	UserGUID    string `json:"user_guid"`
	SenderGUID  string `json:"sender_guid"`
	Username    string `json:"username"`
	DisplayName string `json:"display_name"`
	Name        string `json:"name"`
	Message     string `json:"message"`
	CreatedAt   int64  `json:"created_at"`
}

func (r DMRequest) EffectiveID() string {
	return firstNonEmpty(r.RequestID, r.ID)
}

func (r DMRequest) EffectiveUserGUID() string {
	return firstNonEmpty(r.UserGUID, r.SenderGUID)
}

func (r DMRequest) EffectiveName() string {
	return firstNonEmpty(r.DisplayName, r.Name, r.Username, r.EffectiveUserGUID())
}

func (c *Client) ViewDMRequests(ctx context.Context) ([]DMRequest, error) {
	var resp struct {
		Requests []DMRequest `json:"requests"`
	}
	if err := c.CallTool(ctx, "view_dm_requests", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Requests, nil
}

func (c *Client) AcceptDMRequest(ctx context.Context, requestID string) error {
	return c.CallTool(ctx, "accept_dm_request", map[string]any{"request_id": requestID}, nil)
}

func (c *Client) DenyDMRequest(ctx context.Context, requestID string) error {
	return c.CallTool(ctx, "deny_dm_request", map[string]any{"request_id": requestID}, nil)
}

type CallStatus struct {
	InCall      bool   `json:"in_call"`
	ChannelGUID string `json:"channel_guid,omitempty"`
	CallerName  string `json:"caller_name,omitempty"`
	Ringing     bool   `json:"ringing,omitempty"`
	Duration    int    `json:"duration,omitempty"`
	Muted       bool   `json:"muted,omitempty"`
}

func (c *Client) GetCallStatus(ctx context.Context) (*CallStatus, error) {
	var resp CallStatus
	if err := c.CallTool(ctx, "get_call_status", nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

type OneViewResult struct {
	FilePath string `json:"file_path"`
	Path     string `json:"path"`
	MimeType string `json:"mime_type"`
	Mimetype string `json:"mimetype"`
	FileName string `json:"filename"`
	Name     string `json:"name"`
}

func (r OneViewResult) EffectivePath() string {
	return firstNonEmpty(r.FilePath, r.Path)
}

func (c *Client) OpenOneViewAttachment(ctx context.Context, channelGUID, messageID string) (*OneViewResult, error) {
	var resp OneViewResult
	if err := c.CallTool(ctx, "open_one_view_attachment", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
	}, &resp); err != nil {
		return nil, err
	}
	if resp.EffectivePath() == "" {
		return nil, errors.New("open_one_view_attachment returned empty file_path")
	}
	return &resp, nil
}

// --- Messages, embeds, attachments, reactions ---

type Attachment struct {
	URL         string
	Name        string
	MimeType    string
	Type        string
	OnetimeView bool
}

func (a *Attachment) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		a.URL = s
		return nil
	}
	var obj struct {
		URL         string `json:"url"`
		FileURL     string `json:"file_url"`
		Src         string `json:"src"`
		Path        string `json:"path"`
		Name        string `json:"name"`
		Filename    string `json:"filename"`
		MimeType    string `json:"mime_type"`
		Mimetype    string `json:"mimetype"`
		ContentType string `json:"content_type"`
		Type        string `json:"type"`
		Kind        string `json:"kind"`
		OnetimeView bool   `json:"onetime_view"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	a.URL = firstNonEmpty(obj.URL, obj.FileURL, obj.Src, obj.Path)
	a.Name = firstNonEmpty(obj.Name, obj.Filename)
	a.MimeType = firstNonEmpty(obj.MimeType, obj.Mimetype, obj.ContentType)
	a.Type = firstNonEmpty(obj.Type, obj.Kind)
	a.OnetimeView = obj.OnetimeView
	return nil
}

type ReplyRef struct {
	ID string
}

func (r *ReplyRef) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil
	}
	if trimmed[0] == '"' {
		return json.Unmarshal(trimmed, &r.ID)
	}
	var obj struct {
		ID        string `json:"id"`
		MessageID string `json:"message_id"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	r.ID = firstNonEmpty(obj.ID, obj.MessageID)
	return nil
}

type CardStatus struct {
	Label string
	Color string
}

func (cs *CardStatus) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil
	}
	if trimmed[0] == '"' {
		return json.Unmarshal(trimmed, &cs.Label)
	}
	var obj struct {
		Label string `json:"label"`
		Color string `json:"color"`
	}
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	cs.Label = obj.Label
	cs.Color = obj.Color
	return nil
}

type CardField struct {
	Field string `json:"field"`
	Value string `json:"value"`
}

type MessageContainer struct {
	Type         string       `json:"type"`
	Badge        string       `json:"badge"`
	Title        string       `json:"title"`
	TitleURL     string       `json:"title_url"`
	SubTitle     string       `json:"sub_title"`
	Description  string       `json:"description"`
	Status       *CardStatus  `json:"status"`
	Fields       []CardField  `json:"fields"`
	ImageURL     string       `json:"image_url"`
	Additions    int          `json:"additions"`
	Deletions    int          `json:"deletions"`
	FilesChanged int          `json:"files_changed"`
}

type Embed struct {
	URL         string `json:"url"`
	Title       string `json:"title"`
	Description string `json:"description"`
	SiteName    string `json:"site_name"`
	ImageURL    string `json:"image_url"`
	Image       string `json:"image"`
}

type SharedLocation struct {
	Lat       float64 `json:"lat"`
	Latitude  float64 `json:"latitude"`
	Lng       float64 `json:"lng"`
	Lon       float64 `json:"lon"`
	Longitude float64 `json:"longitude"`
	Label     string  `json:"label"`
	Name      string  `json:"name"`
	Address   string  `json:"address"`
}

func (l *SharedLocation) Coords() (float64, float64, bool) {
	if l == nil {
		return 0, 0, false
	}
	lat := l.Lat
	if lat == 0 {
		lat = l.Latitude
	}
	lon := l.Lng
	if lon == 0 {
		lon = l.Lon
	}
	if lon == 0 {
		lon = l.Longitude
	}
	if lat == 0 && lon == 0 {
		return 0, 0, false
	}
	return lat, lon, true
}

type Reaction struct {
	Emoji     string   `json:"emoji"`
	UserGUIDs []string `json:"user_guids"`
	Users     []string `json:"users"`
	UserGUID  string   `json:"user_guid"`
}

func (r Reaction) EffectiveUsers() []string {
	if len(r.UserGUIDs) > 0 {
		return r.UserGUIDs
	}
	if len(r.Users) > 0 {
		return r.Users
	}
	if r.UserGUID != "" {
		return []string{r.UserGUID}
	}
	return nil
}

type ReactionList []Reaction

func (rl *ReactionList) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil
	}
	if trimmed[0] == '[' {
		var list []Reaction
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return err
		}
		*rl = list
		return nil
	}
	if trimmed[0] == '{' {
		var byEmoji map[string][]string
		if err := json.Unmarshal(trimmed, &byEmoji); err == nil {
			out := make([]Reaction, 0, len(byEmoji))
			for emoji, users := range byEmoji {
				out = append(out, Reaction{Emoji: emoji, UserGUIDs: users})
			}
			*rl = out
			return nil
		}
	}
	return nil
}

type Message struct {
	ID               string            `json:"id"`
	MessageID        string            `json:"message_id"`
	ChannelGUID      string            `json:"channel_guid"`
	ServerGUID       string            `json:"server_guid"`
	Author           string            `json:"author"`
	AuthorUsername   string            `json:"author_username"`
	AuthorGUID       string            `json:"author_guid"`
	IsBot            bool              `json:"is_bot"`
	Content          string            `json:"content"`
	CMS              int64             `json:"cms"`
	Attachments      []Attachment      `json:"attachments"`
	ReplyTo          *ReplyRef         `json:"reply_to"`
	Reactions        ReactionList      `json:"reactions"`
	MessageContainer *MessageContainer `json:"message_container"`
	Embeds           []Embed           `json:"embeds"`
	Location         *SharedLocation   `json:"location"`
	More             json.RawMessage   `json:"more"`
	HasMore          bool              `json:"has_more"`
	HasEmbeds        bool              `json:"has_embeds"`
	Edited           bool              `json:"edited"`
	Deleted          bool              `json:"deleted"`
	// OneView marks a disappearing message: mssgs deletes it for both people once they have seen it.
	OneView bool `json:"one_view"`
}

func (m *Message) EffectiveID() string {
	return firstNonEmpty(m.ID, m.MessageID)
}

func (m *Message) EffectiveAuthorName() string {
	return firstNonEmpty(m.Author, m.AuthorUsername, m.AuthorGUID)
}

type ReadChannelResponse struct {
	ChannelGUID      string    `json:"channel_guid"`
	NewestCMS        int64     `json:"newest_cms"`
	ChannelLatestCMS int64     `json:"channel_latest_cms"`
	Stale            bool      `json:"stale"`
	Messages         []Message `json:"messages"`
}

func (c *Client) ReadChannel(ctx context.Context, channelGUID string, limit int) (*ReadChannelResponse, error) {
	args := map[string]any{"channel_guid": channelGUID}
	if limit > 0 {
		args["limit"] = limit
	}
	var resp ReadChannelResponse
	if err := c.CallTool(ctx, "read_channel", args, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) GetMessage(ctx context.Context, channelGUID, messageID string) (*Message, error) {
	var resp struct {
		ChannelGUID string  `json:"channel_guid"`
		Message     Message `json:"message"`
	}
	if err := c.CallTool(ctx, "get_message", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
	}, &resp); err != nil {
		return nil, err
	}
	if resp.Message.ChannelGUID == "" {
		resp.Message.ChannelGUID = channelGUID
	}
	return &resp.Message, nil
}

func (c *Client) SubscribeChannel(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "subscribe_channel", map[string]any{"channel_guid": channelGUID}, nil)
}

func (c *Client) UnsubscribeChannel(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "unsubscribe_channel", map[string]any{"channel_guid": channelGUID}, nil)
}

type Subscription struct {
	ChannelGUID string `json:"channel_guid"`
	Name        string `json:"name"`
	ServerName  string `json:"server_name"`
	Active      bool   `json:"active"`
	Auto        bool   `json:"auto"`
}

func (c *Client) ListSubscriptions(ctx context.Context) ([]Subscription, error) {
	var resp struct {
		Subscriptions []Subscription `json:"subscriptions"`
	}
	if err := c.CallTool(ctx, "list_subscriptions", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Subscriptions, nil
}

type OutgoingAttachment struct {
	URL  string `json:"url,omitempty"`
	Path string `json:"path,omitempty"`
	Data string `json:"data,omitempty"`
	Type string `json:"type,omitempty"`
	Name string `json:"name,omitempty"`
}

type SendMessageParams struct {
	ChannelGUID string               `json:"channel_guid"`
	Content     string               `json:"content,omitempty"`
	ReplyTo     string               `json:"reply_to,omitempty"`
	MentionUser string               `json:"mention_user,omitempty"`
	Attachments []OutgoingAttachment `json:"attachments,omitempty"`
}

type SendMessageResponse struct {
	MessageID string
	CMS       int64
}

func (c *Client) SendMessage(ctx context.Context, p SendMessageParams) (*SendMessageResponse, error) {
	toolName := "send_message"
	args := map[string]any{
		"channel_guid": p.ChannelGUID,
	}
	if p.Content != "" {
		args["content"] = p.Content
	}
	if p.MentionUser != "" {
		args["mention_user"] = p.MentionUser
	}
	if p.ReplyTo != "" {
		if p.MentionUser == "" {
			toolName = "reply_message"
		}
		args["reply_to"] = p.ReplyTo
	}
	if len(p.Attachments) > 0 {
		args["attachments"] = p.Attachments
	}
	raw, err := c.CallToolRaw(ctx, toolName, args)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		ID        string `json:"id"`
		MessageID string `json:"message_id"`
		CMS       int64  `json:"cms"`
		Message   *struct {
			ID        string `json:"id"`
			MessageID string `json:"message_id"`
			CMS       int64  `json:"cms"`
		} `json:"message"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("failed to decode %s response: %w (raw: %s)", toolName, err, truncate(string(raw), 240))
	}
	out := &SendMessageResponse{
		MessageID: firstNonEmpty(parsed.MessageID, parsed.ID),
		CMS:       parsed.CMS,
	}
	if parsed.Message != nil {
		if out.MessageID == "" {
			out.MessageID = firstNonEmpty(parsed.Message.MessageID, parsed.Message.ID)
		}
		if out.CMS == 0 {
			out.CMS = parsed.Message.CMS
		}
	}
	return out, nil
}

func (c *Client) EditMessage(ctx context.Context, channelGUID, messageID, content string) error {
	return c.CallTool(ctx, "edit_message", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
		"content":      content,
	}, nil)
}

func (c *Client) DeleteMessage(ctx context.Context, channelGUID, messageID string) error {
	return c.CallTool(ctx, "delete_message", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
	}, nil)
}

func (c *Client) AddReaction(ctx context.Context, channelGUID, messageID, emoji string) error {
	return c.CallTool(ctx, "add_reaction", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
		"emoji":        emoji,
	}, nil)
}

func (c *Client) RemoveReaction(ctx context.Context, channelGUID, messageID, emoji string) error {
	return c.CallTool(ctx, "remove_reaction", map[string]any{
		"channel_guid": channelGUID,
		"message_id":   messageID,
		"emoji":        emoji,
	}, nil)
}

func (c *Client) SetTyping(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "set_typing", map[string]any{"channel_guid": channelGUID}, nil)
}

func (c *Client) StopTyping(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "stop_typing", map[string]any{"channel_guid": channelGUID}, nil)
}

func (c *Client) EnterDMChat(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "enter_dm_chat", map[string]any{"channel_guid": channelGUID}, nil)
}

func (c *Client) LeaveDMChat(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "leave_dm_chat", map[string]any{"channel_guid": channelGUID}, nil)
}

func (c *Client) MarkChannelRead(ctx context.Context, channelGUID string) error {
	return c.CallTool(ctx, "mark_channel_read", map[string]any{"channel_guid": channelGUID}, nil)
}

// StreamSSE opens GET /mcp with Accept: text/event-stream and invokes onNotif for each JSON-RPC notification.
func (c *Client) StreamSSE(ctx context.Context, onNotif func(method string, params json.RawMessage)) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := c.sseClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("sse HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)

	var dataLines []string
	flush := func() {
		if len(dataLines) == 0 {
			return
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		var notif rpcNotification
		if err := json.Unmarshal([]byte(payload), &notif); err == nil && notif.Method != "" {
			onNotif(notif.Method, notif.Params)
		}
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			flush()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "data:") {
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
	flush()
	if err := scanner.Err(); err != nil {
		return err
	}
	return io.EOF
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
