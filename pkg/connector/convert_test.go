package connector

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

func TestResolveAssetURL(t *testing.T) {
	c := &MssgsClient{
		Main: &MssgsConnector{
			Config: Config{AssetBaseURL: "https://app.mss.gs"},
		},
	}
	cases := map[string]string{
		"/static/profile-uploads/a.png": "https://app.mss.gs/static/profile-uploads/a.png",
		"static/a.png":                  "https://app.mss.gs/static/a.png",
		"https://cdn.example.com/x.jpg": "https://cdn.example.com/x.jpg",
		"":                              "",
	}
	for in, want := range cases {
		if got := c.resolveAssetURL(in); got != want {
			t.Errorf("resolveAssetURL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestUserLoginMetadataResolveToken(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "mcp.token")
	if err := os.WriteFile(tokPath, []byte("secret-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	meta := &UserLoginMetadata{TokenFile: tokPath}
	got, err := meta.ResolveToken()
	if err != nil {
		t.Fatalf("ResolveToken failed: %v", err)
	}
	if got != "secret-token" {
		t.Fatalf("got %q, want %q", got, "secret-token")
	}
}

func TestDecodeImageDimensionsPNG(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 12, 7))
	img.Set(0, 0, color.RGBA{255, 0, 0, 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	w, h := decodeImageDimensions(buf.Bytes())
	if w != 12 || h != 7 {
		t.Fatalf("got %dx%d, want 12x7", w, h)
	}
}

func TestMatrixContentToMarkdown(t *testing.T) {
	md := matrixContentToMarkdown(&event.MessageEventContent{
		MsgType:       event.MsgText,
		Body:          "hello bold world",
		Format:        event.FormatHTML,
		FormattedBody: "hello <strong>bold</strong> <code>world</code>",
	})
	if !strings.Contains(md, "**bold**") || !strings.Contains(md, "`world`") {
		t.Fatalf("expected markdown formatting, got %q", md)
	}
}

func TestConvertMssgsMessageRichFeatures(t *testing.T) {
	c := &MssgsClient{
		Main: &MssgsConnector{
			Config: Config{AssetBaseURL: "https://app.mss.gs"},
		},
	}
	cm, err := c.convertMssgsMessage(t.Context(), nil, nil, mcpclient.Message{
		ID:          "m1",
		ChannelGUID: "ch1",
		Content:     "hello world",
		CMS:         1700000000000,
		ReplyTo:     &mcpclient.ReplyRef{ID: "m0"},
		Attachments: []mcpclient.Attachment{
			{URL: "/static/secret.jpg", MimeType: "image/jpeg", OnetimeView: true},
		},
		MessageContainer: &mcpclient.MessageContainer{
			Badge:       "repo/app",
			Title:       "PR #1",
			TitleURL:    "https://example.com/pr/1",
			Status:      &mcpclient.CardStatus{Label: "Merged", Color: "purple"},
			Description: "Shipped it",
			Fields:      []mcpclient.CardField{{Field: "Author", Value: "alice"}},
			Additions:   10,
			Deletions:   2,
			FilesChanged: 1,
		},
		Embeds: []mcpclient.Embed{
			{URL: "https://mss.gs", Title: "mssgs", Description: "Privacy-first chat"},
		},
		More: json.RawMessage(`{"location":{"lat":52.3676,"lng":4.9041,"label":"Amsterdam"}}`),
	})
	if err != nil {
		t.Fatalf("convertMssgsMessage failed: %v", err)
	}
	if cm.ReplyTo == nil || string(cm.ReplyTo.MessageID) != "m0" {
		t.Fatalf("unexpected ReplyTo: %+v", cm.ReplyTo)
	}
	if len(cm.Parts) != 3 {
		t.Fatalf("expected 3 parts (location + view-once + text), got %d", len(cm.Parts))
	}
	if cm.Parts[0].Content.MsgType != event.MsgLocation || !strings.HasPrefix(cm.Parts[0].Content.GeoURI, "geo:52.367600,4.904100") {
		t.Fatalf("unexpected location part: %+v", cm.Parts[0].Content)
	}
	if cm.Parts[1].Content.BeeperViewLimited == nil || cm.Parts[1].Content.BeeperViewLimited.Count != 1 {
		t.Fatalf("expected BeeperViewLimited count=1 on view-once part: %+v", cm.Parts[1].Content)
	}
	if _, ok := cm.Parts[1].Extra["com.beeper.unresolved_media"]; !ok {
		t.Fatalf("expected com.beeper.unresolved_media on view-once part")
	}
	if len(cm.Parts[2].Content.BeeperLinkPreviews) != 1 || cm.Parts[2].Content.BeeperLinkPreviews[0].Title != "mssgs" {
		t.Fatalf("expected BeeperLinkPreviews on text part: %+v", cm.Parts[2].Content.BeeperLinkPreviews)
	}
	if !strings.Contains(cm.Parts[2].Content.Body, "PR #1") || !strings.Contains(cm.Parts[2].Content.Body, "+10 / -2") {
		t.Fatalf("expected formatted embed card in body, got %q", cm.Parts[2].Content.Body)
	}
}

func TestParseMuteUntil(t *testing.T) {
	if got := parseMuteUntil(mcpclient.MutedEntry{Indefinite: true}); !got.Equal(event.MutedForever) {
		t.Fatalf("expected MutedForever, got %v", got)
	}
	ts := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	if got := parseMuteUntil(mcpclient.MutedEntry{MutedUntil: ts.UnixMilli()}); !got.Equal(ts) {
		t.Fatalf("got %v, want %v", got, ts)
	}
}
