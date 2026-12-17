package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strings"

	_ "golang.org/x/image/webp"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
	"maunium.net/go/mautrix/id"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return nil, "", "", err
	}
	resp, err := c.assetHTTP.Do(req)
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", "", fmt.Errorf("HTTP %d fetching %s", resp.StatusCode, fullURL)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 50*1024*1024))
	if err != nil {
		return nil, "", "", err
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
	if parsed, err := url.Parse(fullURL); err == nil {
		base := path.Base(parsed.Path)
		if base != "" && base != "/" && base != "." {
			fileName = base
		}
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

func (c *MssgsClient) convertMssgsMessage(
	ctx context.Context,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	msg mcpclient.Message,
) (*bridgev2.ConvertedMessage, error) {
	// Fetch full message details when embeds/more/cards may be truncated or omitted in list reads.
	if c.mcp != nil && msg.ChannelGUID != "" && msg.EffectiveID() != "" &&
		(msg.HasEmbeds || msg.HasMore || msg.MessageContainer != nil || (strings.TrimSpace(msg.Content) == "" && len(msg.Attachments) == 0)) {
		if full, err := c.mcp.GetMessage(ctx, msg.ChannelGUID, msg.EffectiveID()); err == nil && full != nil {
			if full.Content != "" || full.MessageContainer != nil || len(full.Embeds) > 0 || len(full.Attachments) > 0 || full.Location != nil || len(full.More) > 0 {
				msg = *full
			}
		}
	}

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

	partIdx := 0
	nextPartID := func() networkid.PartID {
		if partIdx == 0 {
			partIdx++
			return ""
		}
		pid := networkid.PartID(fmt.Sprintf("p%d", partIdx))
		partIdx++
		return pid
	}

	// Native Matrix location message if mssgs message carries shared location coordinates.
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
			ID:   nextPartID(),
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: event.MsgLocation,
				Body:    label,
				GeoURI:  fmt.Sprintf("geo:%.6f,%.6f", lat, lon),
			},
			DBMetadata: &MessageMetadata{CMS: msg.CMS},
		})
	}

	// Card hero image attachment if present.
	if msg.MessageContainer != nil && msg.MessageContainer.ImageURL != "" && intent != nil && portal != nil {
		msg.Attachments = append(msg.Attachments, mcpclient.Attachment{
			URL:  msg.MessageContainer.ImageURL,
			Type: "image",
		})
	}

	for _, att := range msg.Attachments {
		if att.OnetimeView {
			// Emit a native Beeper view-limited unresolved media placeholder so we do NOT
			// irreversibly consume the view-once attachment until the user taps it in Beeper.
			attType := event.MsgImage
			label := "View-once photo"
			if strings.Contains(strings.ToLower(att.MimeType), "video") || strings.EqualFold(att.Type, "video") {
				attType = event.MsgVideo
				label = "View-once video"
			}
			extra := map[string]any{
				"com.beeper.unresolved_media": map[string]any{
					"channel_guid": msg.ChannelGUID,
					"message_id":   msg.EffectiveID(),
					"kind":         "onetime_view",
				},
			}
			cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
				ID:   nextPartID(),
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
					CMS:       msg.CMS,
					IsOneView: true,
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
			ID:   nextPartID(),
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType:  msgType,
				Body:     fileName,
				FileName: fileName,
				URL:      mxc,
				File:     encFile,
				Info:     info,
			},
			DBMetadata: &MessageMetadata{CMS: msg.CMS},
		})
	}

	if strings.TrimSpace(textBody) != "" || len(cm.Parts) == 0 {
		if strings.TrimSpace(textBody) == "" {
			textBody = "[empty message]"
		}
		content := format.RenderMarkdown(textBody, true, false)
		content.MsgType = event.MsgText

		// Populate Beeper link previews from mssgs embeds.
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
		if c.UserLogin != nil && c.Meta != nil && c.Meta.Username != "" {
			if strings.Contains(strings.ToLower(textBody), "@"+strings.ToLower(c.Meta.Username)) {
				content.Mentions = &event.Mentions{
					UserIDs: []id.UserID{c.UserLogin.UserMXID},
				}
			}
		}

		cm.Parts = append(cm.Parts, &bridgev2.ConvertedMessagePart{
			ID:         nextPartID(),
			Type:       event.EventMessage,
			Content:    &content,
			DBMetadata: &MessageMetadata{CMS: msg.CMS},
		})
	}

	cm.MergeCaption()
	return cm, nil
}
