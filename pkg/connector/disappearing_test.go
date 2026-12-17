package connector

import (
	"encoding/json"
	"errors"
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

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

func disappearingTestClient(bridgeContent bool) *MssgsClient {
	return NewMssgsClient(&MssgsConnector{Config: Config{BridgeDisappearingMessages: &bridgeContent}}, &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: "self1"},
	}, &UserLoginMetadata{UserGUID: "self1"})
}

func parseMessage(t *testing.T, raw string) mcpclient.Message {
	t.Helper()
	var msg mcpclient.Message
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatal(err)
	}
	return msg
}

func TestDisappearingMessageContentStaysInMssgsByDefault(t *testing.T) {
	if (&Config{}).WantDisappearingMessages() {
		t.Fatal("bridging disappearing content must be opt-in")
	}
	c := disappearingTestClient(false)
	msg := parseMessage(t, `{"id":"m1","channel_guid":"ch1","content":"secret words","cms":1000,"one_view":true,
		"attachments":[{"url":"/static/secret.png","name":"secret.png"}],
		"embeds":[{"url":"https://secret.example","title":"secret"}],
		"message_container":{"title":"secret"}}`)

	cm, err := c.convertMssgsMessage(t.Context(), nil, nil, msg)
	if err != nil {
		t.Fatal(err)
	}
	if len(cm.Parts) != 1 || cm.Parts[0].Content.Body != disappearingNotice {
		t.Fatalf("expected only the notice, got %+v", cm.Parts)
	}
	if out, _ := json.Marshal(cm); strings.Contains(string(out), "secret") {
		t.Fatalf("disappearing content reached Matrix: %s", out)
	}
	if meta := cm.Parts[0].DBMetadata.(*MessageMetadata); !meta.Disappearing {
		t.Fatal("expected the message to be marked as disappearing")
	}

	// An edit must not bring the content in either.
	existing := []*database.Message{{ID: "m1", Metadata: &MessageMetadata{Disappearing: true, ContentHash: "other"}}}
	if _, err = c.buildMultipartEdit(t.Context(), nil, nil, existing, msg); !errors.Is(err, bridgev2.ErrIgnoringRemoteEvent) {
		t.Fatalf("expected the edit to be ignored, got %v", err)
	}
}

func TestDisappearingMessageKeepsViewOncePlaceholder(t *testing.T) {
	c := disappearingTestClient(false)
	cm, err := c.convertMssgsMessage(t.Context(), nil, nil, parseMessage(t,
		`{"id":"m1","channel_guid":"ch1","content":"caption","cms":1000,"one_view":true,"attachments":[{"mime_type":"image/jpeg","onetime_view":true}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cm.Parts) != 1 || cm.Parts[0].Content.BeeperViewLimited == nil {
		t.Fatalf("expected the view-once part alone, got %+v", cm.Parts)
	}
	if meta := cm.Parts[0].DBMetadata.(*MessageMetadata); !meta.IsOneView || !meta.Disappearing {
		t.Fatalf("expected a view-once, disappearing message, got %+v", meta)
	}
}

func TestDisappearingMessageContentIsBridgedWhenEnabled(t *testing.T) {
	c := disappearingTestClient(true)
	cm, err := c.convertMssgsMessage(t.Context(), nil, nil, parseMessage(t,
		`{"id":"m1","channel_guid":"ch1","content":"hello","cms":1000,"one_view":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cm.Parts) != 1 || cm.Parts[0].Content.Body != "hello" || !cm.Parts[0].DBMetadata.(*MessageMetadata).Disappearing {
		t.Fatalf("expected the content, marked as disappearing, got %+v", cm.Parts)
	}
}

func TestFindDisappeared(t *testing.T) {
	now := time.UnixMilli(10_000_000)
	bridgedMsg := func(id networkid.MessageID, part networkid.PartID, cms int64, disappearing bool) *database.Message {
		return &database.Message{ID: id, PartID: part, Metadata: &MessageMetadata{CMS: cms, Disappearing: disappearing}}
	}
	bridged := []*database.Message{
		bridgedMsg("older-than-served", "", 500, true),
		bridgedMsg("still-there", "", 2000, true),
		bridgedMsg("gone", "", 3000, true),
		bridgedMsg("gone", "att_0", 3000, true),
		bridgedMsg("ordinary", "", 3500, false),
		bridgedMsg("just-sent", "", now.UnixMilli()-1000, true),
		bridgedMsg("newer-than-served", "", now.UnixMilli()+1000, true),
	}
	served := []mcpclient.Message{{ID: "a", CMS: 1000}, {ID: "still-there", CMS: 2000}, {ID: "b", CMS: now.UnixMilli()}}

	gone := findDisappeared(bridged, served, now)
	if len(gone) != 1 || gone[0].ID != "gone" {
		t.Fatalf("expected only %q, got %+v", "gone", gone)
	}
	// An empty answer says nothing about what is gone.
	if gone = findDisappeared(bridged, nil, now); len(gone) != 0 {
		t.Fatalf("expected nothing to be removed on an empty read, got %+v", gone)
	}
}

func TestViewOnceFileIsDeletedAfterViewing(t *testing.T) {
	file := filepath.Join(t.TempDir(), "m1-photo.jpg")
	if err := os.WriteFile(file, []byte("photo"), 0600); err != nil {
		t.Fatal(err)
	}
	c := disappearingTestClient(false)
	c.removeOneViewFile(file)
	if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected the view-once file to be deleted, got %v", err)
	}
	// Already deleted by mssgs itself: not an error.
	c.removeOneViewFile(file)
}

func TestViewOnceFileIsKeptWhenItCannotBeBridged(t *testing.T) {
	file := filepath.Join(t.TempDir(), "m1-video.mp4")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(file, maxOneViewFileBytes+1); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID any `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		text, _ := json.Marshal(map[string]string{"file_path": file})
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  map[string]any{"content": []map[string]any{{"type": "text", "text": string(text)}}},
		})
	}))
	defer srv.Close()

	c := disappearingTestClient(false)
	c.mcp = mcpclient.New(srv.URL, "tok")
	c.loggedIn.Store(true)
	portal := &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "ch1"}}}
	_, err := c.ResolveMedia(t.Context(), portal, &database.Message{ID: "m1", Metadata: &MessageMetadata{IsOneView: true}}, nil)
	if err == nil || !strings.Contains(err.Error(), "maximum size") {
		t.Fatalf("expected the size limit to refuse the file, got %v", err)
	}
	if _, err = os.Stat(file); err != nil {
		t.Fatalf("the only copy must survive a failed upload: %v", err)
	}
}
