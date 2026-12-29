package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"tgdb/internal/transport"
)

// fakeTGServer simulates Telegram Bot API HTTP endpoints with real per-bot
// ownership, per-bot file_id scoping, 429 injection, and global pin semantics.
type fakeTGServer struct {
	mu           sync.Mutex
	botUsers     map[string]tgUser // token -> tgUser
	nextTopicID  int64
	nextMsgID    int64
	msgs         map[int64]*fakeTGMsg
	files        map[string][]byte // botToken + ":" + fileID -> bytes
	filePaths    map[string][]byte // filePath -> bytes
	pinnedMsgID  int64
	fail429Token string
	fail429Once  bool
	revokedToken string
}

type fakeTGMsg struct {
	id      int64
	topicID int64
	ownerID int64
	text    string
	caption string
	isDoc   bool
	blob    []byte
	deleted bool
}

func newFakeTGServer() (*httptest.Server, *fakeTGServer) {
	f := &fakeTGServer{
		botUsers: map[string]tgUser{
			"TOK1": {ID: 1001, Username: "bot_one"},
			"TOK2": {ID: 1002, Username: "bot_two"},
		},
		nextTopicID: 10,
		nextMsgID:   1,
		msgs:        make(map[int64]*fakeTGMsg),
		files:       make(map[string][]byte),
		filePaths:   make(map[string][]byte),
	}
	srv := httptest.NewServer(http.HandlerFunc(f.handle))
	return srv, f
}

func (f *fakeTGServer) writeOK(w http.ResponseWriter, result any) {
	b, _ := json.Marshal(map[string]any{"ok": true, "result": result})
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func (f *fakeTGServer) writeErr(w http.ResponseWriter, code int, desc string, retryAfter int) {
	resp := map[string]any{"ok": false, "error_code": code, "description": desc}
	if retryAfter > 0 {
		resp["parameters"] = map[string]any{"retry_after": retryAfter}
	}
	b, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(b)
}

func (f *fakeTGServer) handle(w http.ResponseWriter, r *http.Request) {
	// File download route: /file/bot<TOK>/<path>
	if strings.HasPrefix(r.URL.Path, "/file/bot") {
		rest := strings.TrimPrefix(r.URL.Path, "/file/bot")
		parts := strings.SplitN(rest, "/", 2)
		f.mu.Lock()
		data, ok := f.filePaths[parts[1]]
		f.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write(data)
		return
	}

	// Bot API route: /bot<TOK>/<method>
	rest := strings.TrimPrefix(r.URL.Path, "/bot")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 {
		f.writeErr(w, 404, "bad path", 0)
		return
	}
	tok, method := parts[0], parts[1]

	f.mu.Lock()
	defer f.mu.Unlock()

	user, ok := f.botUsers[tok]
	if !ok || tok == f.revokedToken {
		f.writeErr(w, 401, "Unauthorized", 0)
		return
	}
	if f.fail429Once && tok == f.fail429Token && method != "getMe" {
		f.fail429Once = false
		f.writeErr(w, 429, "Too Many Requests: retry after 1", 1)
		return
	}

	readJSONBody := func() map[string]any {
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		return m
	}

	switch method {
	case "getMe":
		f.writeOK(w, user)

	case "createForumTopic":
		m := readJSONBody()
		f.nextTopicID++
		f.writeOK(w, tgForumTopic{MessageThreadID: f.nextTopicID, Name: fmt.Sprint(m["name"])})

	case "sendMessage":
		m := readJSONBody()
		f.nextMsgID++
		tid, _ := m["message_thread_id"].(float64)
		msg := &fakeTGMsg{id: f.nextMsgID, topicID: int64(tid), ownerID: user.ID, text: fmt.Sprint(m["text"])}
		f.msgs[msg.id] = msg
		f.writeOK(w, tgMessage{MessageID: msg.id, MessageThreadID: msg.topicID, From: &user, Text: msg.text})

	case "sendDocument":
		_ = r.ParseMultipartForm(32 << 20)
		tid, _ := strconv.ParseInt(r.FormValue("message_thread_id"), 10, 64)
		caption := r.FormValue("caption")
		file, _, err := r.FormFile("document")
		if err != nil {
			f.writeErr(w, 400, "missing doc", 0)
			return
		}
		data, _ := io.ReadAll(file)
		file.Close()
		f.nextMsgID++
		msg := &fakeTGMsg{id: f.nextMsgID, topicID: tid, ownerID: user.ID, caption: caption, isDoc: true, blob: data}
		f.msgs[msg.id] = msg
		fid := fmt.Sprintf("fid_%s_%d", tok, msg.id)
		f.files[tok+":"+fid] = data
		f.writeOK(w, tgMessage{
			MessageID:       msg.id,
			MessageThreadID: tid,
			From:            &user,
			Caption:         caption,
			Document:        &tgDocument{FileID: fid, FileSize: int64(len(data))},
		})

	case "editMessageText":
		m := readJSONBody()
		mid := int64(m["message_id"].(float64))
		orig, ok := f.msgs[mid]
		if !ok || orig.deleted || orig.ownerID != user.ID || orig.isDoc {
			f.writeErr(w, 400, "message can't be edited", 0)
			return
		}
		orig.text = fmt.Sprint(m["text"])
		f.writeOK(w, tgMessage{MessageID: orig.id, From: &user, Text: orig.text})

	case "deleteMessage":
		m := readJSONBody()
		mid := int64(m["message_id"].(float64))
		if msg, ok := f.msgs[mid]; ok {
			msg.deleted = true
		}
		f.writeOK(w, true)

	case "deleteMessages":
		m := readJSONBody()
		if arr, ok := m["message_ids"].([]any); ok {
			for _, raw := range arr {
				if idf, ok := raw.(float64); ok {
					if msg, ok := f.msgs[int64(idf)]; ok {
						msg.deleted = true
					}
				}
			}
		}
		f.writeOK(w, true)

	case "forwardMessage":
		m := readJSONBody()
		mid := int64(m["message_id"].(float64))
		orig, ok := f.msgs[mid]
		if !ok || orig.deleted {
			f.writeErr(w, 400, "Bad Request: message to forward not found", 0)
			return
		}
		f.nextMsgID++
		fwd := &fakeTGMsg{id: f.nextMsgID, ownerID: user.ID, text: orig.text, caption: orig.caption, isDoc: orig.isDoc, blob: orig.blob}
		f.msgs[fwd.id] = fwd
		out := tgMessage{MessageID: fwd.id, From: &user, Text: fwd.text, Caption: fwd.caption}
		if fwd.isDoc {
			// Fresh bot-scoped file_id for the forwarding bot!
			fid := fmt.Sprintf("fid_%s_%d", tok, fwd.id)
			f.files[tok+":"+fid] = fwd.blob
			out.Document = &tgDocument{FileID: fid, FileSize: int64(len(fwd.blob))}
		}
		f.writeOK(w, out)

	case "pinChatMessage":
		m := readJSONBody()
		f.pinnedMsgID = int64(m["message_id"].(float64))
		f.writeOK(w, true)

	case "getChat":
		ch := tgChat{ID: -100123}
		if pm, ok := f.msgs[f.pinnedMsgID]; ok && !pm.deleted {
			ch.PinnedMessage = &tgMessage{MessageID: pm.id, MessageThreadID: pm.topicID, Text: pm.text}
		}
		f.writeOK(w, ch)

	case "getFile":
		m := readJSONBody()
		fid := fmt.Sprint(m["file_id"])
		data, ok := f.files[tok+":"+fid]
		if !ok {
			f.writeErr(w, 400, "Bad Request: wrong file_id", 0)
			return
		}
		fpath := fmt.Sprintf("docs/%s.bin", fid)
		f.filePaths[fpath] = data
		f.writeOK(w, tgFile{FileID: fid, FilePath: fpath, FileSize: int64(len(data))})

	default:
		f.writeErr(w, 404, "unknown method "+method, 0)
	}
}

func TestBotPoolFailoverCoWOverflowAndCrossBotRescue(t *testing.T) {
	ctx := context.Background()
	srv, fake := newFakeTGServer()
	defer srv.Close()

	pool, err := NewBotPool(ctx, Config{
		Tokens:       []string{"TOK1", "TOK2"},
		ChatID:       -100123,
		BaseURL:      srv.URL,
		PerBotPerMin: 6000, // fast for unit tests
	})
	if err != nil {
		t.Fatalf("NewBotPool failed: %v", err)
	}

	// Verify immutable numeric BotIDs discovered from getMe.
	stats := pool.BotStats()
	if len(stats) != 2 || stats[0].BotID != 1001 || stats[1].BotID != 1002 {
		t.Fatalf("unexpected bot stats: %+v", stats)
	}

	// 1. Test 429 failover: fail TOK1 once -> should seamlessly succeed via TOK2!
	fake.mu.Lock()
	fake.fail429Token = "TOK1"
	fake.fail429Once = true
	fake.mu.Unlock()

	ref, err := pool.PutRow(ctx, 11, []byte(`{"_t":"users","_id":"u1","_v":1,"d":{"name":"alice"}}`), "")
	if err != nil {
		t.Fatalf("PutRow with 429 failover failed: %v", err)
	}

	// 2. Test in-place edit fast path (same owner bot, text -> text).
	ref2, rehomed, err := pool.UpdateRow(ctx, ref, []byte(`{"_t":"users","_id":"u1","_v":2,"d":{"name":"alice2"}}`), "")
	if err != nil || rehomed || ref2.MsgID != ref.MsgID {
		t.Fatalf("expected in-place edit, got err=%v rehomed=%v ref=%+v", err, rehomed, ref2)
	}

	// 3. Test text -> >4096 UTF-16 overflow triggers transparent CoW re-home to sendDocument!
	bigPayload := []byte(strings.Repeat("x", transport.MaxTextUTF16Units+200))
	docRef, rehomed, err := pool.UpdateRow(ctx, ref2, bigPayload, `{"_t":"users","_id":"u1","_v":3,"_doc":true}`)
	if err != nil || !rehomed || !docRef.IsDoc || docRef.FileID == "" {
		t.Fatalf("expected CoW doc overflow, got err=%v rehomed=%v ref=%+v", err, rehomed, docRef)
	}

	// 4. Test cross-bot file_id rescue: revoke the bot that uploaded docRef!
	fake.mu.Lock()
	if docRef.BotID == 1001 {
		fake.revokedToken = "TOK1"
	} else {
		fake.revokedToken = "TOK2"
	}
	fake.mu.Unlock()

	rc, err := pool.DownloadBlob(ctx, docRef)
	if err != nil {
		t.Fatalf("cross-bot file_id rescue failed: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, bigPayload) {
		t.Fatalf("rescued payload mismatch: len=%d want=%d", len(got), len(bigPayload))
	}

	// 5. Test PinManifest + LoadManifest + ScanGap.
	mBytes := []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":1}`)
	mRef, err := pool.PinManifest(ctx, 11, mBytes)
	if err != nil {
		t.Fatalf("PinManifest failed: %v", err)
	}
	loaded, lRef, err := pool.LoadManifest(ctx)
	if err != nil || lRef.MsgID != mRef.MsgID || !bytes.Equal(loaded, mBytes) {
		t.Fatalf("LoadManifest mismatch: err=%v ref=%+v got=%q", err, lRef, string(loaded))
	}

	msgs, head, err := pool.ScanGap(ctx, 11, 1)
	if err != nil || head < mRef.MsgID || len(msgs) == 0 {
		t.Fatalf("ScanGap failed: err=%v head=%d len=%d", err, head, len(msgs))
	}
}

func TestScrubTokenErrAndManifestEpochRank(t *testing.T) {
	rawErr := fmt.Errorf(`Post "https://api.telegram.org/bot123456789:FAKE_TOKEN_FOR_SCRUB_TEST_ONLY/sendMessage": dial tcp: i/o timeout`)
	scrubbed := scrubTokenErr(rawErr)
	if strings.Contains(scrubbed.Error(), "123456789") || strings.Contains(scrubbed.Error(), "FAKE_TOKEN") {
		t.Fatalf("token was NOT scrubbed from error: %s", scrubbed.Error())
	}
	if !strings.Contains(scrubbed.Error(), "/bot[REDACTED]/sendMessage") {
		t.Fatalf("unexpected scrubbed format: %s", scrubbed.Error())
	}

	// Higher Epoch with LOWER MsgID MUST beat lower Epoch with higher MsgID!
	higherEpoch := rankManifest([]byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":5,"seq":1}`), 100)
	staleEpoch := rankManifest([]byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":4,"seq":99}`), 999)
	if !isHigherRank(higherEpoch, staleEpoch) {
		t.Fatalf("expected epoch 5 (msg 100) to outrank epoch 4 (msg 999)")
	}
	if isHigherRank(staleEpoch, higherEpoch) {
		t.Fatalf("stale epoch 4 must NOT outrank epoch 5")
	}
}
