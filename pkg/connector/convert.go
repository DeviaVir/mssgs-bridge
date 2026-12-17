package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	_ "golang.org/x/image/webp"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
	"maunium.net/go/mautrix/id"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

const maxAssetDownloadBytes = 50 * 1024 * 1024

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	return ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified()
}

// newSafeAssetHTTPClient builds an HTTP client that blocks SSRF against private/loopback/link-local IPs
// across both initial requests and redirect hops.
func newSafeAssetHTTPClient(allowTestHosts ...string) *http.Client {
	allowed := make(map[string]bool, len(allowTestHosts))
	for _, h := range allowTestHosts {
		if h != "" {
			allowed[strings.ToLower(h)] = true
		}
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			if !allowed[strings.ToLower(host)] {
				ips, err := net.DefaultResolver.LookupIP(ctx, "ip", host)
				if err != nil {
					return nil, err
				}
				for _, ip := range ips {
					if isBlockedIP(ip) {
						return nil, fmt.Errorf("blocked download from non-public IP %s (%s)", ip, host)
					}
				}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(host, port))
		},
	}
	return &http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects")
			}
			if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
				return fmt.Errorf("disallowed redirect scheme %q", req.URL.Scheme)
			}
			return nil
		},
	}
}

func (c *MssgsClient) resolveAssetURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") {
		return raw
	}
	base := strings.TrimRight(c.Main.Config.AssetBaseURL, "/")
	if strings.HasPrefix(raw, "/") {
		return base + raw
	}
	return base + "/" + raw
}

func (c *MssgsClient) downloadAsset(ctx context.Context, rawURL string) ([]byte, string, string, error) {
	fullURL := c.resolveAssetURL(rawURL)
	if fullURL == "" {
		return nil, "", "", fmt.Errorf("empty asset url")
	}
	parsed, err := url.Parse(fullURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, "", "", fmt.Errorf("unsupported asset URL %q", fullURL)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, "", "", err
	}
	httpClient := c.assetHTTP
	if httpClient == nil {
		httpClient = newSafeAssetHTTPClient()
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", "", fmt.Errorf("HTTP %d fetching %s", resp.StatusCode, fullURL)
	}
	// Read limit+1 bytes so oversized payloads fail explicitly instead of silently truncating.
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAssetDownloadBytes+1))
	if err != nil {
		return nil, "", "", err
	}
	if len(data) > maxAssetDownloadBytes {
		return nil, "", "", fmt.Errorf("asset exceeds maximum allowed size of %d bytes", maxAssetDownloadBytes)
	}
	ct := resp.Header.Get("Content-Type")
	if ct != "" {
		if mediaType, _, err := mime.ParseMediaType(ct); err == nil {
			ct = mediaType
		}
	}
	if ct == "" || ct == "application/octet-stream" {
		ct = http.DetectContentType(data)
	}
	fileName := "attachment"
	base := path.Base(parsed.Path)
	if base != "" && base != "/" && base != "." {
		fileName = base
	}
	return data, ct, fileName, nil
}

func decodeImageDimensions(data []byte) (int, int) {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return 0, 0
	}
	return cfg.Width, cfg.Height
}

func computeMessageFingerprint(msg mcpclient.Message) string {
	h := sha256.New()
	h.Write([]byte(msg.Content))
	h.Write([]byte{0})
	for _, a := range msg.Attachments {
		h.Write([]byte(a.URL))
		h.Write([]byte{0})
	}
	if msg.MessageContainer != nil {
		b, _ := json.Marshal(msg.MessageContainer)
		h.Write(b)
		h.Write([]byte{0})
	}
	if loc := extractLocationFromMessage(msg); loc != nil {
		b, _ := json.Marshal(loc)
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func formatMessageContainer(mc *mcpclient.MessageContainer) string {
	if mc == nil {
		return ""
	}
	var lines []string
	var header []string
	if mc.Badge != "" {
		header = append(header, "`"+mc.Badge+"`")
	}
	if mc.Title != "" {
		if mc.TitleURL != "" {
			header = append(header, fmt.Sprintf("**[%s](%s)**", mc.Title, mc.TitleURL))
		} else {
			header = append(header, fmt.Sprintf("**%s**", mc.Title))
		}
	}
	if mc.Status != nil && mc.Status.Label != "" {
		header = append(header, fmt.Sprintf("[%s]", mc.Status.Label))
	}
	if len(header) > 0 {
		lines = append(lines, strings.Join(header, " "))
	}
	if mc.SubTitle != "" {
		lines = append(lines, "*"+mc.SubTitle+"*")
	}
	if mc.Description != "" {
		lines = append(lines, mc.Description)
	}
	for _, f := range mc.Fields {
		if f.Field != "" || f.Value != "" {
			lines = append(lines, fmt.Sprintf("- **%s:** %s", f.Field, f.Value))
		}
	}
	if mc.Additions > 0 || mc.Deletions > 0 || mc.FilesChanged > 0 {
		lines = append(lines, fmt.Sprintf("`+%d / -%d (%d files)`", mc.Additions, mc.Deletions, mc.FilesChanged))
	}
	return strings.Join(lines, "\n")
}

func extractLocationFromMessage(msg mcpclient.Message) *mcpclient.SharedLocation {
	if msg.Location != nil {
		if _, _, ok := msg.Location.Coords(); ok {
			return msg.Location
		}
	}
	if len(msg.More) > 0 {
		var loc mcpclient.SharedLocation
		if json.Unmarshal(msg.More, &loc) == nil {
			if _, _, ok := loc.Coords(); ok {
				return &loc
			}
		}
		var wrapped struct {
			Location *mcpclient.SharedLocation `json:"location"`
		}
		if json.Unmarshal(msg.More, &wrapped) == nil && wrapped.Location != nil {
			if _, _, ok := wrapped.Location.Coords(); ok {
				return wrapped.Location
			}
		}
	}
	return nil
}

func matrixContentToMarkdown(content *event.MessageEventContent) string {
	if content == nil {
		return ""
	}
	if content.Format == event.FormatHTML && content.FormattedBody != "" {
		md := strings.TrimSpace(format.HTMLToMarkdown(content.FormattedBody))
		if md != "" {
			if content.MsgType == event.MsgEmote {
				return "_" + md + "_"
			}
			return md
		}
	}
	body := content.Body
	if content.MsgType == event.MsgEmote {
		body = "_" + body + "_"
	}
	return body
}

// replaceInlineCustomEmojis replaces :name: shortcodes outside <code>/<pre> tags with Matrix inline emoticon <img> tags.
func replaceInlineCustomEmojis(formattedHTML string, lookup func(name string) (id.ContentURIString, bool)) (string, bool) {
	if formattedHTML == "" || !strings.Contains(formattedHTML, ":") {
		return formattedHTML, false
	}
	var out strings.Builder
	changed := false
	inCodeDepth := 0
	i := 0
	for i < len(formattedHTML) {
		if formattedHTML[i] == '<' {
			end := strings.IndexByte(formattedHTML[i:], '>')
			if end < 0 {
				out.WriteString(formattedHTML[i:])
				break
			}
			tag := formattedHTML[i : i+end+1]
			lower := strings.ToLower(tag)
			if strings.HasPrefix(lower, "<code") || strings.HasPrefix(lower, "<pre") {
				inCodeDepth++
			} else if (strings.HasPrefix(lower, "</code") || strings.HasPrefix(lower, "</pre")) && inCodeDepth > 0 {
				inCodeDepth--
			}
			out.WriteString(tag)
			i += end + 1
			continue
		}
		nextTag := strings.IndexByte(formattedHTML[i:], '<')
		var seg string
		if nextTag < 0 {
			seg = formattedHTML[i:]
			i = len(formattedHTML)
		} else {
			seg = formattedHTML[i : i+nextTag]
			i += nextTag
		}
		if inCodeDepth > 0 || !strings.Contains(seg, ":") {
			out.WriteString(seg)
			continue
		}
		replaced := customEmojiRe.ReplaceAllStringFunc(seg, func(match string) string {
			name := match[1 : len(match)-1]
			mxc, ok := lookup(name)
			if !ok || mxc == "" {
				return match
			}
			changed = true
			escapedName := html.EscapeString(":" + name + ":")
			return fmt.Sprintf(`<img data-mx-emoticon src="%s" alt="%s" title="%s" height="24"/>`, html.EscapeString(string(mxc)), escapedName, escapedName)
		})
		out.WriteString(replaced)
	}
	return out.String(), changed
}

func (c *MssgsClient) resolveCustomEmojiMXC(ctx context.Context, serverGUID, name string) (id.ContentURIString, bool) {
	if serverGUID == "" || name == "" {
		return "", false
	}
	key := strings.ToLower(name)
	c.mu.RLock()
	emoji, ok := c.customEmojis[serverGUID][key]
	if ok {
		if mxc, cached := c.emojiMXCCache[emoji.EffectiveURL()]; cached {
			c.mu.RUnlock()
			return mxc, true
		}
	}
	c.mu.RUnlock()
	if !ok || emoji.EffectiveURL() == "" || c.UserLogin == nil || c.UserLogin.Bridge == nil || c.UserLogin.Bridge.Bot == nil {
		return "", false
	}
	data, ct, fn, err := c.downloadAsset(ctx, emoji.EffectiveURL())
	if err != nil {
		return "", false
	}
	mxc, _, err := c.UserLogin.Bridge.Bot.UploadMedia(ctx, "", data, fn, ct)
	if err != nil || mxc == "" {
		return "", false
	}
	c.mu.Lock()
	c.emojiMXCCache[emoji.EffectiveURL()] = mxc
	c.mu.Unlock()
	return mxc, true
}

func (c *MssgsClient) convertMssgsMessage(
	ctx context.Context,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	msg mcpclient.Message,
) (*bridgev2.ConvertedMessage, error) {
	oneView := msg.OneView
	if c.hidesDisappearing(msg) {
		msg = disappearingStandIn(msg)
	}
	if c.mcp != nil && msg.ChannelGUID != "" && msg.EffectiveID() != "" &&
		(msg.HasEmbeds || msg.HasMore || msg.MessageContainer != nil || (strings.TrimSpace(msg.Content) == "" && len(msg.Attachments) == 0)) {
		if full, err := c.mcp.GetMessage(ctx, msg.ChannelGUID, msg.EffectiveID()); err == nil && full != nil {
			if full.Content != "" || full.MessageContainer != nil || len(full.Embeds) > 0 || len(full.Attachments) > 0 || full.Location != nil || len(full.More) > 0 {
				msg = *full
				msg.OneView = oneView
			}
		}
	}

	fingerprint := computeMessageFingerprint(msg)
	cm := &bridgev2.ConvertedMessage{}
	if msg.ReplyTo != nil && msg.ReplyTo.ID != "" {
		cm.ReplyTo = &networkid.MessageOptionalPartID{
			MessageID: networkid.MessageID(msg.ReplyTo.ID),
		}
	}

	textBody := msg.Content
	if cardText := formatMessageContainer(msg.MessageContainer); cardText != "" {
		if textBody != "" {
			textBody += "\n\n" + cardText
		} else {
			textBody = cardText
		}
	}

	if loc := extractLocationFromMessage(msg); loc != nil {
		lat, lon, _ := loc.Coords()
		label := loc.Label
		if label == "" {
			label = loc.Name
		}
		if label == "" {
			label = loc.Address
		}
		if label == "" {
			label = fmt.Sprintf("Location (%.5f, %.5f)", lat, lon)
		}
		cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
			ID:   "loc",
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: event.MsgLocation,
				Body:    label,
				GeoURI:  fmt.Sprintf("geo:%.6f,%.6f", lat, lon),
			},
			DBMetadata: &MessageMetadata{CMS: msg.CMS, ContentHash: fingerprint},
		})
	}

	if msg.MessageContainer != nil && msg.MessageContainer.ImageURL != "" && intent != nil && portal != nil {
		msg.Attachments = append(msg.Attachments, mcpclient.Attachment{
			URL:  msg.MessageContainer.ImageURL,
			Type: "image",
		})
	}

	for i, att := range msg.Attachments {
		partID := networkid.PartID(fmt.Sprintf("att_%d", i))
		if att.OnetimeView {
			attType := event.MsgImage
			label := "View-once photo"
			if strings.Contains(strings.ToLower(att.MimeType), "video") || strings.EqualFold(att.Type, "video") {
				attType = event.MsgVideo
				label = "View-once video"
			}
			extra := map[string]any{
				"com.beeper.unresolved_media": map[string]any{
					"kind": "onetime_view",
				},
			}
			cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
				ID:   partID,
				Type: event.EventMessage,
				Content: &event.MessageEventContent{
					MsgType: attType,
					Body:    label,
					BeeperViewLimited: &event.BeeperViewLimitedMedia{
						Type:  "count",
						Count: 1,
					},
				},
				Extra: extra,
				DBMetadata: &MessageMetadata{
					CMS:         msg.CMS,
					ContentHash: fingerprint,
					IsOneView:   true,
				},
			})
			continue
		}
		if att.URL == "" || intent == nil || portal == nil {
			continue
		}
		data, mimeType, fileName, err := c.downloadAsset(ctx, att.URL)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("url", att.URL).Msg("Failed to download mssgs attachment; falling back to link")
			link := c.resolveAssetURL(att.URL)
			if textBody != "" {
				textBody += "\n" + link
			} else {
				textBody = link
			}
			continue
		}
		if att.Name != "" {
			fileName = att.Name
		}
		if att.MimeType != "" && (mimeType == "" || mimeType == "application/octet-stream") {
			mimeType = att.MimeType
		}
		mxc, encFile, err := intent.UploadMedia(ctx, portal.MXID, data, fileName, mimeType)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("filename", fileName).Msg("Failed to upload mssgs attachment to Matrix")
			continue
		}
		info := &event.FileInfo{
			MimeType: mimeType,
			Size:     len(data),
		}
		msgType := event.MsgFile
		switch {
		case strings.HasPrefix(mimeType, "image/"):
			msgType = event.MsgImage
			if w, h := decodeImageDimensions(data); w > 0 && h > 0 {
				info.Width = w
				info.Height = h
			}
		case strings.HasPrefix(mimeType, "video/"):
			msgType = event.MsgVideo
		case strings.HasPrefix(mimeType, "audio/"):
			msgType = event.MsgAudio
		}
		cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
			ID:   partID,
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType:  msgType,
				Body:     fileName,
				FileName: fileName,
				URL:      mxc,
				File:     encFile,
				Info:     info,
			},
			DBMetadata: &MessageMetadata{CMS: msg.CMS, ContentHash: fingerprint},
		})
	}

	if strings.TrimSpace(textBody) != "" || len(cm.Parts) == 0 {
		if strings.TrimSpace(textBody) == "" {
			textBody = "[empty message]"
		}
		content := format.RenderMarkdown(textBody, true, false)
		content.MsgType = event.MsgText

		// Render inline :custom_emoji: shortcodes from the server's custom emoji cache.
		serverGUID := msg.ServerGUID
		if serverGUID == "" && portal != nil {
			if meta, _ := portal.Metadata.(*PortalMetadata); meta != nil {
				serverGUID = meta.ServerGUID
			}
		}
		if serverGUID != "" && strings.Contains(textBody, ":") {
			htmlBody := content.FormattedBody
			if htmlBody == "" {
				htmlBody = html.EscapeString(content.Body)
			}
			if updatedHTML, ok := replaceInlineCustomEmojis(htmlBody, func(name string) (id.ContentURIString, bool) {
				return c.resolveCustomEmojiMXC(ctx, serverGUID, name)
			}); ok {
				content.Format = event.FormatHTML
				content.FormattedBody = updatedHTML
			}
		}

		for _, emb := range msg.Embeds {
			if emb.URL == "" && emb.Title == "" {
				continue
			}
			lp := &event.BeeperLinkPreview{
				LinkPreview: event.LinkPreview{
					CanonicalURL: emb.URL,
					Title:        emb.Title,
					Description:  emb.Description,
					SiteName:     emb.SiteName,
				},
				MatchedURL: emb.URL,
			}
			imgURL := emb.ImageURL
			if imgURL == "" {
				imgURL = emb.Image
			}
			if imgURL != "" && intent != nil && portal != nil {
				if data, mimeType, fileName, err := c.downloadAsset(ctx, imgURL); err == nil {
					if mxc, encFile, err := intent.UploadMedia(ctx, portal.MXID, data, fileName, mimeType); err == nil {
						lp.ImageURL = mxc
						lp.ImageEncryption = encFile
						lp.ImageType = mimeType
						lp.ImageSize = event.IntOrString(len(data))
						if w, h := decodeImageDimensions(data); w > 0 && h > 0 {
							lp.ImageWidth = event.IntOrString(w)
							lp.ImageHeight = event.IntOrString(h)
						}
					}
				}
			}
			content.BeeperLinkPreviews = append(content.BeeperLinkPreviews, lp)
		}

		// Populate Matrix m.mentions when our own username is @mentioned.
		if c.UserLogin != nil {
			username := c.currentUsername()
			if username != "" && strings.Contains(strings.ToLower(textBody), "@"+strings.ToLower(username)) {
				content.Mentions = &event.Mentions{
					UserIDs: []id.UserID{c.UserLogin.UserMXID},
				}
			}
		}

		cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
			ID:         "",
			Type:       event.EventMessage,
			Content:    &content,
			DBMetadata: &MessageMetadata{CMS: msg.CMS, ContentHash: fingerprint},
		})
	}

	if oneView {
		for _, part := range cm.Parts {
			if meta, ok := part.DBMetadata.(*MessageMetadata); ok && meta != nil {
				meta.Disappearing = true
			}
		}
	}

	cm.MergeCaption()
	return cm, nil
}
