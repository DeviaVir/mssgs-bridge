package connector

import (
	"bytes"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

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

func TestValidateMCPURL(t *testing.T) {
	if _, err := ValidateMCPURL("http://127.0.0.1:7444/mcp", nil); err != nil {
		t.Fatalf("expected loopback MCP URL to pass, got %v", err)
	}
	if _, err := ValidateMCPURL("https://evil.example/mcp", nil); err == nil {
		t.Fatal("expected non-allowlisted MCP host to fail")
	}
	if _, err := ValidateMCPURL("file:///etc/passwd", nil); err == nil {
		t.Fatal("expected non-http scheme to fail")
	}
}

func TestValidateTokenFileAndResolveToken(t *testing.T) {
	allowedDir := t.TempDir()
	otherDir := t.TempDir()

	goodTok := filepath.Join(allowedDir, "mcp.token")
	if err := os.WriteFile(goodTok, []byte("secret-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	badTok := filepath.Join(otherDir, "other.token")
	if err := os.WriteFile(badTok, []byte("nope\n"), 0600); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowedDir, "escape.token")
	if err := os.Symlink(badTok, escapeLink); err != nil {
		t.Fatal(err)
	}

	meta := &UserLoginMetadata{TokenFile: goodTok}
	got, err := meta.ResolveToken([]string{allowedDir})
	if err != nil || got != "secret-token" {
		t.Fatalf("ResolveToken good file: got %q, err=%v", got, err)
	}

	metaOutside := &UserLoginMetadata{TokenFile: badTok}
	if _, err := metaOutside.ResolveToken([]string{allowedDir}); err == nil {
		t.Fatal("expected token file outside allowed_token_dirs to be rejected")
	}

	metaEscape := &UserLoginMetadata{TokenFile: escapeLink}
	if _, err := metaEscape.ResolveToken([]string{allowedDir}); err == nil {
		t.Fatal("expected symlink escaping allowed_token_dirs to be rejected")
	}
}

func TestSafeAssetClientBlocksLoopbackSSRF(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("internal secret"))
	}))
	defer srv.Close()

	c := &MssgsClient{
		Main:      &MssgsConnector{Config: Config{AssetBaseURL: "https://app.mss.gs"}},
		assetHTTP: newSafeAssetHTTPClient(),
	}
	if _, _, _, err := c.downloadAsset(t.Context(), srv.URL+"/secret"); err == nil {
		t.Fatal("expected safe asset client to block loopback SSRF target")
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

func TestReplaceInlineCustomEmojisSkipsCode(t *testing.T) {
	in := `hello :party: and <code>:party:</code> plus <pre>:party:</pre> and :unknown:`
	out, changed := replaceInlineCustomEmojis(in, func(name string) (id.ContentURIString, bool) {
		if name == "party" {
			return "mxc://example.org/party", true
		}
		return "", false
	})
	if !changed {
		t.Fatal("expected changed=true")
	}
	if !strings.Contains(out, `<img data-mx-emoticon src="mxc://example.org/party" alt=":party:"`) {
		t.Fatalf("expected inline emoticon img tag, got %q", out)
	}
	if !strings.Contains(out, `<code>:party:</code>`) || !strings.Contains(out, `<pre>:party:</pre>`) {
		t.Fatalf("code spans/blocks must not be rewritten, got %q", out)
	}
	if !strings.Contains(out, `:unknown:`) {
		t.Fatalf("unknown emoji must stay literal, got %q", out)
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
			Badge:        "repo/app",
			Title:        "PR #1",
			TitleURL:     "https://example.com/pr/1",
			Status:       &mcpclient.CardStatus{Label: "Merged", Color: "purple"},
			Description:  "Shipped it",
			Fields:       []mcpclient.CardField{{Field: "Author", Value: "alice"}},
			Additions:    10,
			Deletions:    2,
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
		t.Fatalf("expected BeeperLinkPreviews on text part: %+v", cm.Parts[2].Content)
	}
	if !strings.Contains(cm.Parts[2].Content.Body, "PR #1") || !strings.Contains(cm.Parts[2].Content.Body, "+10 / -2") {
		t.Fatalf("expected formatted embed card in body, got %q", cm.Parts[2].Content.Body)
	}
}

func TestBuildMultipartEditMatchesPartIDs(t *testing.T) {
	c := &MssgsClient{
		Main: &MssgsConnector{Config: Config{AssetBaseURL: "https://app.mss.gs"}},
	}
	existing := []*database.Message{
		{PartID: "", MXID: "$text"},
		{PartID: "stale_att", MXID: "$old"},
	}
	edit, err := c.buildMultipartEdit(t.Context(), nil, nil, existing, mcpclient.Message{
		ID:      "m1",
		Content: "updated text",
		CMS:     1700000000000,
	})
	if err != nil {
		t.Fatalf("buildMultipartEdit failed: %v", err)
	}
	if len(edit.ModifiedParts) != 1 || edit.ModifiedParts[0].Part.MXID != "$text" {
		t.Fatalf("expected text part to be modified, got %+v", edit.ModifiedParts)
	}
	if len(edit.DeletedParts) != 1 || edit.DeletedParts[0].MXID != "$old" {
		t.Fatalf("expected stale part to be deleted, got %+v", edit.DeletedParts)
	}
}

func TestResolveMediaSecurityGuards(t *testing.T) {
	c := NewMssgsClient(&MssgsConnector{}, &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: "loginA"},
	}, &UserLoginMetadata{})
	c.mcp = mcpclient.New("http://127.0.0.1:7444/mcp", "tok")
	c.loggedIn.Store(true)

	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "ch1", Receiver: "loginA"}}}

	// Wrong receiver
	if _, err := c.ResolveMedia(t.Context(), portal, &database.Message{
		Room:     networkid.PortalKey{ID: "ch1", Receiver: "loginB"},
		Metadata: &MessageMetadata{IsOneView: true},
	}, nil); err == nil {
		t.Fatal("expected receiver mismatch error")
	}

	// Not a one-view message
	if _, err := c.ResolveMedia(t.Context(), portal, &database.Message{
		Room:     networkid.PortalKey{ID: "ch1", Receiver: "loginA"},
		Metadata: &MessageMetadata{IsOneView: false},
	}, nil); err == nil {
		t.Fatal("expected non-one-view error")
	}

	// Already opened
	if _, err := c.ResolveMedia(t.Context(), portal, &database.Message{
		Room:     networkid.PortalKey{ID: "ch1", Receiver: "loginA"},
		Metadata: &MessageMetadata{IsOneView: true, OneViewOpened: true},
	}, nil); err == nil {
		t.Fatal("expected already-opened error")
	}
}

func TestGetCapabilitiesDynamicHashAndSpaceIsolation(t *testing.T) {
	c := NewMssgsClient(&MssgsConnector{}, &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: "u1"},
	}, &UserLoginMetadata{})
	c.servers["srv1"] = mcpclient.ManageableServer{ServerGUID: "srv1", Name: "MySrv"}

	dmPortal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "ch1"}, RoomType: database.RoomTypeDM}}
	dmCaps := c.GetCapabilities(t.Context(), dmPortal)
	if dmCaps.ID != "" {
		t.Fatalf("expected empty explicit ID for dynamic content hashing, got %q", dmCaps.ID)
	}
	if !dmCaps.CustomEmojiReactions || dmCaps.File[event.CapMsgSticker] == nil {
		t.Fatalf("expected custom emoji reactions and sticker capabilities on DM portal")
	}

	spacePortal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: PortalPrefixServer + "srv1"}, RoomType: database.RoomTypeSpace}}
	spaceCaps := c.GetCapabilities(t.Context(), spacePortal)
	if spaceCaps.State[event.StateRoomName.Type] == nil || spaceCaps.State[event.StateRoomAvatar.Type] == nil {
		t.Fatalf("expected manageable server space to advertise rename and avatar state capabilities")
	}
	if spaceCaps.Reply != event.CapLevelUnsupported {
		t.Fatalf("expected space portal not to advertise message reply capability, got %v", spaceCaps.Reply)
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

func TestIsNonCanonicalSendID(t *testing.T) {
	if !isNonCanonicalSendID("") {
		t.Fatal("empty id should be non-canonical")
	}
	if !isNonCanonicalSendID("a586f4bae918ac15b51f71ec180883c0b89a3b96c2da26baddcaa91a3d8c8050") {
		t.Fatal("64-char hex guid should be non-canonical")
	}
	if !isNonCanonicalSendID("local-api-1797490595738-123") {
		t.Fatal("local-api-* temp id should be non-canonical")
	}
	if isNonCanonicalSendID("l01ZZ0efa-d7e1ffb0-fc1a-4d72-9a57-6250a50c8c1b") {
		t.Fatal("l01ZZ... id should be canonical")
	}
	if isNonCanonicalSendID("evtZZd416-697e80fd-1751-34f3-f027-ffe74f9272b0") {
		t.Fatal("evtZZ... id should be canonical")
	}
}

func TestInflightSendEchoSuppressionAndCanonicalCapture(t *testing.T) {
	c := NewMssgsClient(&MssgsConnector{}, &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: "self1"},
	}, &UserLoginMetadata{UserGUID: "self1"})

	w := &inflightSend{
		channelGUID: "ch1",
		content:     "https://github.com/DeviaVir/mssgs-bridge",
		startedAt:   time.Now(),
		matchedCh:   make(chan mcpclient.Message, 1),
	}
	c.registerInflightSend(w)
	defer c.unregisterInflightSend(w)

	// 1. Synthetic hex-GUID echo emitted by local-api:add-event should be suppressed, not delivered to matchedCh.
	hexEcho := mcpclient.Message{
		ID:          "a586f4bae918ac15b51f71ec180883c0b89a3b96c2da26baddcaa91a3d8c8050",
		ChannelGUID: "ch1",
		AuthorGUID:  "self1",
		Content:     "https://github.com/DeviaVir/mssgs-bridge",
		CMS:         1797490595738,
	}
	if !c.matchInflightSend(hexEcho) {
		t.Fatal("expected hex echo to match inflight send")
	}
	select {
	case m := <-w.matchedCh:
		t.Fatalf("did not expect non-canonical hex echo on matchedCh, got %+v", m)
	default:
	}

	// 2. Canonical ws:message_create echo should be suppressed AND delivered to matchedCh.
	canonicalEcho := mcpclient.Message{
		ID:          "l01ZZ0efa-d7e1ffb0-fc1a-4d72-9a57-6250a50c8c1b",
		ChannelGUID: "ch1",
		AuthorGUID:  "self1",
		Content:     "https://github.com/DeviaVir/mssgs-bridge",
		CMS:         1797490595738,
	}
	if !c.matchInflightSend(canonicalEcho) {
		t.Fatal("expected canonical echo to match inflight send")
	}
	select {
	case got := <-w.matchedCh:
		if got.EffectiveID() != canonicalEcho.ID {
			t.Fatalf("got canonical id %q, want %q", got.EffectiveID(), canonicalEcho.ID)
		}
	default:
		t.Fatal("expected canonical echo on matchedCh")
	}
	if !c.isRecentlySentCMS("ch1", 1797490595738) {
		t.Fatal("expected (ch1, cms) to be marked recently sent")
	}
}

func TestBuildMultipartEditIgnoresLinkPreviewUnfurl(t *testing.T) {
	c := NewMssgsClient(&MssgsConnector{}, &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: "u1"},
	}, &UserLoginMetadata{})
	origMsg := mcpclient.Message{
		ID:      "l01ZZ0efa-1",
		Content: "https://github.com/DeviaVir/mssgs-bridge check it out",
		CMS:     1797490595738,
	}
	existing := []*database.Message{{
		ID:     "l01ZZ0efa-1",
		PartID: "",
		Metadata: &MessageMetadata{
			CMS:         origMsg.CMS,
			ContentHash: computeMessageFingerprint(origMsg),
		},
	}}

	// Server-side link preview unfurl adds Embeds without changing Content.
	unfurled := origMsg
	unfurled.Embeds = []mcpclient.Embed{{
		URL:   "https://github.com/DeviaVir/mssgs-bridge",
		Title: "GitHub - DeviaVir/mssgs-bridge",
	}}
	if _, err := c.buildMultipartEdit(t.Context(), nil, nil, existing, unfurled); !errors.Is(err, bridgev2.ErrIgnoringRemoteEvent) {
		t.Fatalf("expected ErrIgnoringRemoteEvent for embed-only update, got %v", err)
	}

	// Genuine text edit must still produce a ConvertedEdit.
	edited := unfurled
	edited.Content = "https://github.com/DeviaVir/mssgs-bridge updated text"
	res, err := c.buildMultipartEdit(t.Context(), nil, nil, existing, edited)
	if err != nil {
		t.Fatalf("unexpected error for real text edit: %v", err)
	}
	if res == nil || len(res.ModifiedParts) != 1 {
		t.Fatalf("expected 1 modified part, got %+v", res)
	}
}

func TestHandleMatrixMessageCanonicalizesHexGUID(t *testing.T) {
	const (
		hexID       = "a586f4bae918ac15b51f71ec180883c0b89a3b96c2da26baddcaa91a3d8c8050"
		canonicalID = "l01ZZ0efa-d7e1ffb0-fc1a-4d72-9a57-6250a50c8c1b"
		cmsVal      = int64(1797490595738)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		name, _ := req.Params["name"].(string)
		var payload string
		switch name {
		case "send_message":
			payload = `{"sent":true,"id":"` + hexID + `","cms":1797490595738}`
		case "read_channel":
			payload = `{"channel_guid":"ch1","messages":[{"id":"` + canonicalID + `","channel_guid":"ch1","author_guid":"self1","content":"hello world","cms":1797490595738}]}`
		default:
			payload = `{}`
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": payload}},
			},
		})
	}))
	defer srv.Close()

	c := NewMssgsClient(&MssgsConnector{}, &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: "self1"},
	}, &UserLoginMetadata{UserGUID: "self1"})
	c.mcp = mcpclient.New(srv.URL, "tok")
	c.loggedIn.Store(true)

	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "ch1"}}}
	mm := &bridgev2.MatrixMessage{}
	mm.Portal = portal
	mm.Content = &event.MessageEventContent{MsgType: event.MsgText, Body: "hello world"}
	resp, err := c.HandleMatrixMessage(t.Context(), mm)
	if err != nil {
		t.Fatalf("HandleMatrixMessage failed: %v", err)
	}
	if string(resp.DB.ID) != canonicalID {
		t.Fatalf("expected canonical ID %q, got %q", canonicalID, resp.DB.ID)
	}
	if !c.isRecentlySent(hexID) || !c.isRecentlySent(canonicalID) || !c.isRecentlySentCMS("ch1", cmsVal) {
		t.Fatalf("expected hex ID, canonical ID, and (channel, cms) to be marked recently sent")
	}
}
