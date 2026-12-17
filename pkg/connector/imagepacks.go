package connector

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

const (
	ImagePackPrefix       = "mssgs://"
	ImagePackURLStickers  = "mssgs://stickers"
	ImagePackServerPrefix = "mssgs://server/"
)

var customEmojiRe = regexp.MustCompile(`:([a-zA-Z0-9_+-]{2,64}):`)

var _ bridgev2.StickerImportingNetworkAPI = (*MssgsClient)(nil)

func (c *MssgsClient) refreshCustomEmojis(ctx context.Context) {
	if c.mcp == nil {
		return
	}
	c.mu.RLock()
	serverGUIDs := make([]string, 0, len(c.servers))
	for sg := range c.servers {
		serverGUIDs = append(serverGUIDs, sg)
	}
	c.mu.RUnlock()

	for _, sg := range serverGUIDs {
		emojis, err := c.mcp.ListCustomEmojis(ctx, sg)
		if err != nil {
			continue
		}
		byName := make(map[string]mcpclient.CustomEmoji, len(emojis))
		for _, e := range emojis {
			if e.Name != "" && e.EffectiveURL() != "" {
				byName[strings.ToLower(e.Name)] = e
			}
		}
		c.mu.Lock()
		c.customEmojis[sg] = byName
		c.mu.Unlock()
	}
}

func (c *MssgsClient) ListImagePacks(ctx context.Context) ([]*event.ImagePackMetadata, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	c.syncAccountAuxState(ctx)

	var packs []*event.ImagePackMetadata

	if stickers, err := c.mcp.ListStickers(ctx); err == nil && len(stickers) > 0 {
		packs = append(packs, &event.ImagePackMetadata{
			DisplayName: "mssgs Stickers",
			Usage:       []event.ImagePackUsage{event.ImagePackUsageSticker},
			Attribution: "mss.gs",
			BridgedPack: &event.BridgedStickerPack{
				Network: "mssgs",
				URL:     ImagePackURLStickers,
			},
		})
	}

	c.mu.RLock()
	servers := make([]mcpclient.ManageableServer, 0, len(c.servers))
	for _, s := range c.servers {
		servers = append(servers, s)
	}
	c.mu.RUnlock()

	for _, srv := range servers {
		emojis, err := c.mcp.ListCustomEmojis(ctx, srv.ServerGUID)
		if err != nil || len(emojis) == 0 {
			continue
		}
		packURL := fmt.Sprintf("%s%s/emojis", ImagePackServerPrefix, srv.ServerGUID)
		packs = append(packs, &event.ImagePackMetadata{
			DisplayName: fmt.Sprintf("%s Emojis", srv.Name),
			Usage:       []event.ImagePackUsage{event.ImagePackUsageEmoji},
			Attribution: "mss.gs",
			BridgedPack: &event.BridgedStickerPack{
				Network: "mssgs",
				URL:     packURL,
			},
		})
	}

	return packs, nil
}

func (c *MssgsClient) DownloadImagePack(ctx context.Context, packURL string) (*bridgev2.ImportedImagePack, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}

	switch {
	case packURL == ImagePackURLStickers:
		return c.downloadStickerPack(ctx)

	case strings.HasPrefix(packURL, ImagePackServerPrefix) && strings.HasSuffix(packURL, "/emojis"):
		serverGUID := strings.TrimSuffix(strings.TrimPrefix(packURL, ImagePackServerPrefix), "/emojis")
		return c.downloadServerEmojiPack(ctx, serverGUID, packURL)

	default:
		return nil, fmt.Errorf("unknown mssgs image pack URL %q", packURL)
	}
}

func (c *MssgsClient) downloadStickerPack(ctx context.Context) (*bridgev2.ImportedImagePack, error) {
	stickers, err := c.mcp.ListStickers(ctx)
	if err != nil {
		return nil, err
	}
	images := make(map[string]*event.ImagePackImage, len(stickers))
	var avatarMXC id.ContentURIString

	for i, s := range stickers {
		var data []byte
		var mimeType, fileName string
		if p := s.EffectivePath(); p != "" {
			b, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			data = b
			fileName = filepath.Base(p)
			mimeType = s.MimeType
			if mimeType == "" {
				mimeType = http.DetectContentType(data)
			}
		} else if s.URL != "" {
			b, ct, fn, err := c.downloadAsset(ctx, s.URL)
			if err != nil {
				continue
			}
			data, mimeType, fileName = b, ct, fn
		} else {
			continue
		}

		mxc, _, err := c.UserLogin.Bridge.Bot.UploadMedia(ctx, "", data, fileName, mimeType)
		if err != nil {
			continue
		}
		if avatarMXC == "" {
			avatarMXC = mxc
		}
		info := &event.FileInfo{MimeType: mimeType, Size: len(data)}
		if w, h := decodeImageDimensions(data); w > 0 && h > 0 {
			info.Width = w
			info.Height = h
		}
		key := sanitizeShortcode(s.EffectiveName(), fmt.Sprintf("sticker_%d", i+1))
		images[key] = &event.ImagePackImage{
			URL:  mxc,
			Body: s.EffectiveName(),
			Info: info,
		}
	}

	return &bridgev2.ImportedImagePack{
		Shortcode: "mssgs-stickers",
		Content: &event.ImagePackEventContent{
			Images: images,
			Metadata: event.ImagePackMetadata{
				DisplayName: "mssgs Stickers",
				AvatarURL:   avatarMXC,
				Usage:       []event.ImagePackUsage{event.ImagePackUsageSticker},
				Attribution: "mss.gs",
				BridgedPack: &event.BridgedStickerPack{
					Network: "mssgs",
					URL:     ImagePackURLStickers,
				},
			},
		},
	}, nil
}

func (c *MssgsClient) downloadServerEmojiPack(ctx context.Context, serverGUID, packURL string) (*bridgev2.ImportedImagePack, error) {
	emojis, err := c.mcp.ListCustomEmojis(ctx, serverGUID)
	if err != nil {
		return nil, err
	}
	c.mu.RLock()
	srv := c.servers[serverGUID]
	c.mu.RUnlock()
	srvName := srv.Name
	if srvName == "" {
		srvName = "mssgs Server"
	}

	images := make(map[string]*event.ImagePackImage, len(emojis))
	var avatarMXC id.ContentURIString
	if srv.Icon != "" {
		if data, ct, fn, err := c.downloadAsset(ctx, srv.Icon); err == nil {
			if mxc, _, err := c.UserLogin.Bridge.Bot.UploadMedia(ctx, "", data, fn, ct); err == nil {
				avatarMXC = mxc
			}
		}
	}

	for i, e := range emojis {
		if e.EffectiveURL() == "" {
			continue
		}
		data, ct, fn, err := c.downloadAsset(ctx, e.EffectiveURL())
		if err != nil {
			continue
		}
		mxc, _, err := c.UserLogin.Bridge.Bot.UploadMedia(ctx, "", data, fn, ct)
		if err != nil {
			continue
		}
		if avatarMXC == "" {
			avatarMXC = mxc
		}
		info := &event.FileInfo{MimeType: ct, Size: len(data)}
		if w, h := decodeImageDimensions(data); w > 0 && h > 0 {
			info.Width = w
			info.Height = h
		}
		key := sanitizeShortcode(e.Name, fmt.Sprintf("emoji_%d", i+1))
		images[key] = &event.ImagePackImage{
			URL:  mxc,
			Body: ":" + key + ":",
			Info: info,
		}
	}

	return &bridgev2.ImportedImagePack{
		Shortcode: "mssgs-server-" + serverGUID,
		Content: &event.ImagePackEventContent{
			Images: images,
			Metadata: event.ImagePackMetadata{
				DisplayName: fmt.Sprintf("%s Emojis", srvName),
				AvatarURL:   avatarMXC,
				Usage:       []event.ImagePackUsage{event.ImagePackUsageEmoji},
				Attribution: "mss.gs",
				BridgedPack: &event.BridgedStickerPack{
					Network: "mssgs",
					URL:     packURL,
				},
			},
		},
	}, nil
}

func sanitizeShortcode(name, fallback string) string {
	s := strings.Trim(strings.TrimSpace(name), ":")
	s = strings.ReplaceAll(s, " ", "_")
	if s == "" {
		return fallback
	}
	return s
}
