package mcpclient

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientCallsAndParsing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, ": connected\n\n")
			fmt.Fprint(w, `data: {"jsonrpc":"2.0","method":"notifications/mssgs/message","params":{"id":"m1","channel_guid":"ch1","author_guid":"u2","content":"hi","cms":1700000000000}}`+"\n\n")
			fmt.Fprint(w, `data: {"jsonrpc":"2.0","method":"notifications/mssgs/reaction","params":{"channel_guid":"ch1","message_id":"m1","user_guid":"u2","emoji":"🔥"}}`+"\n\n")
			fmt.Fprint(w, `data: {"jsonrpc":"2.0","method":"notifications/mssgs/call","params":{"channel_guid":"ch1","state":"ringing","caller_name":"bob"}}`+"\n\n")
			return
		}
		var req struct {
			ID     int64           `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.Unmarshal(req.Params, &params)

		// Test multiline SSE response with JSON-RPC ID matching on get_account.
		if params.Name == "get_account" {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n")
			fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%d,\n", req.ID)
			fmt.Fprint(w, "data: \"result\":{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"account\\\":{\\\"user_guid\\\":\\\"u1\\\",\\\"username\\\":\\\"alice\\\",\\\"upload_limit_bytes\\\":26214400}}\"}]}}\n\n")
			return
		}

		w.Header().Set("Content-Type", "application/json")
		var payload string
		switch params.Name {
		case "read_channel":
			payload = `{"channel_guid":"ch1","newest_cms":1700000000001,"channel_latest_cms":1700000000001,"stale":false,"messages":[{"id":"m1","channel_guid":"ch1","author_guid":"u2","author":"bob","content":"hello","cms":1700000000001,"reply_to":"m0","reactions":{"👍":["u1","u2"]},"attachments":["/static/a.png",{"url":"/static/b.jpg","name":"b.jpg","onetime_view":true}]}]}`
		case "send_message", "reply_message":
			payload = `{"message_id":"m2","cms":1700000000002}`
		case "list_mutes":
			payload = `{"muted_channels":[{"channel_guid":"ch1","indefinite":true}],"muted_servers":[{"server_guid":"s1","muted_until":1900000000000}]}`
		case "list_blocked":
			payload = `{"blocked":[{"user_guid":"u9","username":"spammer"}],"total":1}`
		case "view_dm_requests":
			payload = `{"requests":[{"request_id":"req1","user_guid":"u3","username":"charlie","display_name":"Charlie"}]}`
		case "open_one_view_attachment":
			payload = `{"file_path":"/tmp/oneview.jpg","mime_type":"image/jpeg","filename":"oneview.jpg"}`
		case "list_pinned_messages":
			payload = `{"channel_guid":"ch1","messages":[{"id":"m1","content":"pinned!"}]}`
		case "list_custom_emojis":
			payload = `{"emojis":[{"name":"party","image_url":"/static/emojis/party.png"}]}`
		case "list_stickers":
			payload = `{"stickers":[{"id":"st1","name":"wave","file_path":"/tmp/wave.png"}]}`
		case "list_story_users":
			payload = `{"users":[{"user_guid":"u2","username":"bob","display_name":"Bob"}]}`
		case "search_messages":
			payload = `{"hits":[{"message_id":"m1","channel_guid":"ch1","channel_name":"general","author":"bob","snippet":"«hello»"}]}`
		default:
			payload = `{}`
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"content": []map[string]any{{"type": "text", "text": payload}},
			},
		})
	}))
	defer srv.Close()

	cli := New(srv.URL, "test-tok")
	ctx := context.Background()

	acc, err := cli.GetAccount(ctx)
	if err != nil {
		t.Fatalf("GetAccount failed: %v", err)
	}
	if acc.UserGUID != "u1" || acc.Username != "alice" {
		t.Fatalf("unexpected account: %+v", acc)
	}

	rc, err := cli.ReadChannel(ctx, "ch1", 10)
	if err != nil {
		t.Fatalf("ReadChannel failed: %v", err)
	}
	if len(rc.Messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(rc.Messages))
	}
	m := rc.Messages[0]
	if m.ReplyTo == nil || m.ReplyTo.ID != "m0" {
		t.Fatalf("unexpected reply_to: %+v", m.ReplyTo)
	}
	if len(m.Reactions) != 1 || m.Reactions[0].Emoji != "👍" || len(m.Reactions[0].EffectiveUsers()) != 2 {
		t.Fatalf("unexpected reactions: %+v", m.Reactions)
	}
	if len(m.Attachments) != 2 || m.Attachments[0].URL != "/static/a.png" || !m.Attachments[1].OnetimeView {
		t.Fatalf("unexpected attachments: %+v", m.Attachments)
	}

	sent, err := cli.SendMessage(ctx, SendMessageParams{ChannelGUID: "ch1", Content: "yo", MentionUser: "u2"})
	if err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}
	if sent.MessageID != "m2" || sent.CMS != 1700000000002 {
		t.Fatalf("unexpected send response: %+v", sent)
	}

	mutes, err := cli.ListMutes(ctx)
	if err != nil || len(mutes.MutedChannels) != 1 || len(mutes.MutedServers) != 1 {
		t.Fatalf("unexpected mutes: %+v, err=%v", mutes, err)
	}

	blocked, err := cli.ListBlocked(ctx)
	if err != nil || len(blocked) != 1 || blocked[0].UserGUID != "u9" {
		t.Fatalf("unexpected blocked: %+v, err=%v", blocked, err)
	}

	reqs, err := cli.ViewDMRequests(ctx)
	if err != nil || len(reqs) != 1 || reqs[0].EffectiveID() != "req1" {
		t.Fatalf("unexpected dm requests: %+v, err=%v", reqs, err)
	}

	ov, err := cli.OpenOneViewAttachment(ctx, "ch1", "m1")
	if err != nil || ov.EffectivePath() != "/tmp/oneview.jpg" {
		t.Fatalf("unexpected one-view result: %+v, err=%v", ov, err)
	}

	pins, err := cli.ListPinnedMessages(ctx, "ch1")
	if err != nil || len(pins) != 1 || pins[0].EffectiveID() != "m1" {
		t.Fatalf("unexpected pins: %+v, err=%v", pins, err)
	}

	emojis, err := cli.ListCustomEmojis(ctx, "s1")
	if err != nil || len(emojis) != 1 || emojis[0].Name != "party" {
		t.Fatalf("unexpected emojis: %+v, err=%v", emojis, err)
	}

	stickers, err := cli.ListStickers(ctx)
	if err != nil || len(stickers) != 1 || stickers[0].EffectiveName() != "wave" {
		t.Fatalf("unexpected stickers: %+v, err=%v", stickers, err)
	}

	storyUsers, err := cli.ListStoryUsers(ctx)
	if err != nil || len(storyUsers) != 1 || storyUsers[0].Username != "bob" {
		t.Fatalf("unexpected story users: %+v, err=%v", storyUsers, err)
	}

	hits, err := cli.SearchMessages(ctx, "hello", "s1", "ch1", 5)
	if err != nil || len(hits) != 1 || hits[0].MessageID != "m1" {
		t.Fatalf("unexpected search hits: %+v, err=%v", hits, err)
	}

	var methods []string
	_ = cli.StreamSSE(ctx, func(method string, params json.RawMessage) {
		methods = append(methods, method)
	})
	if len(methods) != 3 || methods[0] != "notifications/mssgs/message" || methods[1] != "notifications/mssgs/reaction" || methods[2] != "notifications/mssgs/call" {
		t.Fatalf("unexpected SSE methods: %v", methods)
	}
}

func TestClientRejectsRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://evil.example/steal", http.StatusFound)
	}))
	defer srv.Close()

	cli := New(srv.URL, "secret-token")
	if _, err := cli.GetAccount(context.Background()); err == nil {
		t.Fatal("expected error when MCP endpoint redirects")
	}
}
