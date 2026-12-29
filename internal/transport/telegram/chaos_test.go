package telegram

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"tgdb/internal/transport"
)

// strictChaosTGServer models real Telegram Supergroup bot-to-bot isolation across 4 bots,
// per-bot pinned message visibility, per-bot update_id queues, 429 storms, persistent 500s,
// token revocation (401), and raw TCP connection drops via http.Hijacker.
type strictChaosTGServer struct {
	mu       sync.Mutex
	chatID   int64
	botUsers map[string]tgUser // token -> tgUser

	nextTopicID int64
	nextMsgID   int64
	msgs        map[int64]*chaosMsg
	files       map[string][]byte // token + ":" + fileID -> bytes
	filePaths   map[string][]byte // filePath -> bytes

	// Real Telegram isolation: each bot sees its OWN pin (or a human pin if set).
	botPins  map[int64]int64 // botID -> msgID
	humanPin int64

	// Per-bot independent getUpdates queues & flush tracking.
	updates    map[string][]tgUpdate
	nextUpdID  map[string]int64
	flushCount map[string]int

	// Fault injection controls.
	revoked          map[string]bool
	fail429Count     map[string]int    // "TOK:method" -> remaining 429s
	fail429RetrySec  int
	persist500       map[string]bool   // "TOK:method:msgID" -> always 500
	dropTCPMethod    map[string]bool   // method -> hijack & close TCP conn
	dropTCPDownloads bool
}

type chaosMsg struct {
	id      int64
	topicID int64
	ownerID int64 // 0 or humanID for human messages
	isHuman bool
	text    string
	caption string
	isDoc   bool
	blob    []byte
	deleted bool
}

var chaosTokens = []string{
	"100001:SECRET_ALPHA_TOKEN_111",
	"100002:SECRET_BRAVO_TOKEN_222",
	"100003:SECRET_CHARLIE_TOKEN_333",
	"100004:SECRET_DELTA_TOKEN_444",
}

func newStrictChaosTGServer(chatID int64) (*httptest.Server, *strictChaosTGServer) {
	s := &strictChaosTGServer{
		chatID: chatID,
		botUsers: map[string]tgUser{
			chaosTokens[0]: {ID: 2001, Username: "chaos_bot_1"},
			chaosTokens[1]: {ID: 2002, Username: "chaos_bot_2"},
			chaosTokens[2]: {ID: 2003, Username: "chaos_bot_3"},
			chaosTokens[3]: {ID: 2004, Username: "chaos_bot_4"},
		},
		nextTopicID:     10,
		nextMsgID:       0,
		msgs:            make(map[int64]*chaosMsg),
		files:           make(map[string][]byte),
		filePaths:       make(map[string][]byte),
		botPins:         make(map[int64]int64),
		updates:         make(map[string][]tgUpdate),
		nextUpdID:       make(map[string]int64),
		flushCount:      make(map[string]int),
		revoked:         make(map[string]bool),
		fail429Count:    make(map[string]int),
		fail429RetrySec: 1,
		persist500:      make(map[string]bool),
		dropTCPMethod:   make(map[string]bool),
	}
	srv := httptest.NewServer(http.HandlerFunc(s.handle))
	return srv, s
}

func (s *strictChaosTGServer) hijackAndDrop(w http.ResponseWriter) bool {
	hj, ok := w.(http.Hijacker)
	if !ok {
		return false
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func (s *strictChaosTGServer) writeOK(w http.ResponseWriter, result any) {
	b, _ := json.Marshal(map[string]any{"ok": true, "result": result})
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func (s *strictChaosTGServer) writeErr(w http.ResponseWriter, code int, desc string, retryAfter int) {
	resp := map[string]any{"ok": false, "error_code": code, "description": desc}
	if retryAfter > 0 {
		resp["parameters"] = map[string]any{"retry_after": retryAfter}
	}
	b, _ := json.Marshal(resp)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

func (s *strictChaosTGServer) handle(w http.ResponseWriter, r *http.Request) {
	// File download route: /file/bot<TOK>/<path>
	if strings.HasPrefix(r.URL.Path, "/file/bot") {
		s.mu.Lock()
		drop := s.dropTCPDownloads
		s.mu.Unlock()
		if drop {
			if s.hijackAndDrop(w) {
				return
			}
		}
		rest := strings.TrimPrefix(r.URL.Path, "/file/bot")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) != 2 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		s.mu.Lock()
		data, ok := s.filePaths[parts[1]]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
		return
	}

	// Bot API route: /bot<TOK>/<method>
	rest := strings.TrimPrefix(r.URL.Path, "/bot")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 {
		s.writeErr(w, 404, "bad path", 0)
		return
	}
	tok, method := parts[0], parts[1]

	s.mu.Lock()
	if s.dropTCPMethod[method] {
		s.mu.Unlock()
		if s.hijackAndDrop(w) {
			return
		}
		return
	}

	user, ok := s.botUsers[tok]
	if !ok || s.revoked[tok] {
		s.mu.Unlock()
		s.writeErr(w, 401, "Unauthorized", 0)
		return
	}

	if method != "getMe" {
		key := tok + ":" + method
		if rem := s.fail429Count[key]; rem > 0 {
			s.fail429Count[key] = rem - 1
			retrySec := s.fail429RetrySec
			s.mu.Unlock()
			s.writeErr(w, 429, fmt.Sprintf("Too Many Requests: retry after %d", retrySec), retrySec)
			return
		}
	}
	s.mu.Unlock()

	readJSON := func() map[string]any {
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		return m
	}

	switch method {
	case "getMe":
		s.writeOK(w, user)

	case "createForumTopic":
		m := readJSON()
		s.mu.Lock()
		s.nextTopicID++
		tid := s.nextTopicID
		s.mu.Unlock()
		s.writeOK(w, tgForumTopic{MessageThreadID: tid, Name: fmt.Sprint(m["name"])})

	case "sendMessage":
		m := readJSON()
		tid, _ := m["message_thread_id"].(float64)
		s.mu.Lock()
		s.nextMsgID++
		msg := &chaosMsg{
			id:      s.nextMsgID,
			topicID: int64(tid),
			ownerID: user.ID,
			text:    fmt.Sprint(m["text"]),
		}
		s.msgs[msg.id] = msg
		s.mu.Unlock()
		s.writeOK(w, tgMessage{MessageID: msg.id, MessageThreadID: msg.topicID, From: &user, Text: msg.text})

	case "sendDocument":
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			s.writeErr(w, 400, "multipart parse failed: "+err.Error(), 0)
			return
		}
		tid, _ := strconv.ParseInt(r.FormValue("message_thread_id"), 10, 64)
		caption := r.FormValue("caption")
		file, _, err := r.FormFile("document")
		if err != nil {
			s.writeErr(w, 400, "missing document", 0)
			return
		}
		data, err := io.ReadAll(file)
		_ = file.Close()
		if err != nil {
			s.writeErr(w, 500, "read upload failed", 0)
			return
		}
		s.mu.Lock()
		s.nextMsgID++
		msg := &chaosMsg{
			id:      s.nextMsgID,
			topicID: tid,
			ownerID: user.ID,
			caption: caption,
			isDoc:   true,
			blob:    data,
		}
		s.msgs[msg.id] = msg
		fid := fmt.Sprintf("fid_%d_%d", user.ID, msg.id)
		s.files[tok+":"+fid] = data
		s.mu.Unlock()
		s.writeOK(w, tgMessage{
			MessageID:       msg.id,
			MessageThreadID: tid,
			From:            &user,
			Caption:         caption,
			Document:        &tgDocument{FileID: fid, FileSize: int64(len(data))},
		})

	case "forwardMessage":
		m := readJSON()
		mid := int64(m["message_id"].(float64))
		s.mu.Lock()
		if s.persist500[fmt.Sprintf("%s:forwardMessage:%d", tok, mid)] {
			s.mu.Unlock()
			s.writeErr(w, 500, "Internal Server Error: upstream storage glitch", 0)
			return
		}
		orig, ok := s.msgs[mid]
		// STRICT BOT-TO-BOT ISOLATION: Bot B CANNOT forward Bot A's messages!
		if !ok || orig.deleted || (!orig.isHuman && orig.ownerID != user.ID) {
			s.mu.Unlock()
			s.writeErr(w, 400, "Bad Request: message to forward not found", 0)
			return
		}
		s.nextMsgID++
		fwd := &chaosMsg{
			id:      s.nextMsgID,
			ownerID: user.ID,
			text:    orig.text,
			caption: orig.caption,
			isDoc:   orig.isDoc,
			blob:    orig.blob,
		}
		s.msgs[fwd.id] = fwd
		out := tgMessage{MessageID: fwd.id, From: &user, Text: fwd.text, Caption: fwd.caption}
		if fwd.isDoc {
			fid := fmt.Sprintf("fid_%d_%d", user.ID, fwd.id)
			s.files[tok+":"+fid] = fwd.blob
			out.Document = &tgDocument{FileID: fid, FileSize: int64(len(fwd.blob))}
		}
		s.mu.Unlock()
		s.writeOK(w, out)

	case "deleteMessage":
		m := readJSON()
		mid := int64(m["message_id"].(float64))
		s.mu.Lock()
		orig, ok := s.msgs[mid]
		// STRICT BOT-TO-BOT ISOLATION: Bot B cannot delete Bot A's message!
		if !ok || orig.deleted || (!orig.isHuman && orig.ownerID != user.ID) {
			s.mu.Unlock()
			s.writeErr(w, 400, "Bad Request: message to delete not found", 0)
			return
		}
		orig.deleted = true
		s.mu.Unlock()
		s.writeOK(w, true)

	case "deleteMessages":
		m := readJSON()
		s.mu.Lock()
		if arr, ok := m["message_ids"].([]any); ok {
			for _, raw := range arr {
				if idf, ok := raw.(float64); ok {
					if orig, ok := s.msgs[int64(idf)]; ok && (orig.isHuman || orig.ownerID == user.ID) {
						orig.deleted = true
					}
				}
			}
		}
		s.mu.Unlock()
		s.writeOK(w, true)

	case "pinChatMessage":
		m := readJSON()
		mid := int64(m["message_id"].(float64))
		s.mu.Lock()
		orig, ok := s.msgs[mid]
		// STRICT BOT-TO-BOT ISOLATION: Bot B cannot pin Bot A's message!
		if !ok || orig.deleted || (!orig.isHuman && orig.ownerID != user.ID) {
			s.mu.Unlock()
			s.writeErr(w, 400, "Bad Request: message to pin not found", 0)
			return
		}
		s.botPins[user.ID] = mid
		// Broadcast pinned_message service event to all bots' getUpdates queues
		// (simulating real Telegram supergroup pin notifications for WatchExternal!).
		for bTok := range s.botUsers {
			s.nextUpdID[bTok]++
			uid := s.nextUpdID[bTok]
			pm := &tgMessage{
				MessageID:       orig.id,
				MessageThreadID: orig.topicID,
				From:            &tgUser{ID: orig.ownerID},
				Text:            orig.text,
				Caption:         orig.caption,
			}
			s.updates[bTok] = append(s.updates[bTok], tgUpdate{
				UpdateID: uid,
				Message: &tgMessage{
					MessageID:     orig.id,
					Chat:          &tgChatRef{ID: s.chatID},
					PinnedMessage: pm,
				},
			})
		}
		s.mu.Unlock()
		s.writeOK(w, true)

	case "getChat":
		s.mu.Lock()
		ch := tgChat{ID: s.chatID}
		pinID := s.botPins[user.ID]
		if s.humanPin > pinID {
			pinID = s.humanPin
		}
		if pm, ok := s.msgs[pinID]; ok && !pm.deleted {
			tgPM := &tgMessage{
				MessageID:       pm.id,
				MessageThreadID: pm.topicID,
				From:            &tgUser{ID: pm.ownerID},
				Text:            pm.text,
				Caption:         pm.caption,
			}
			if pm.isDoc {
				fid := fmt.Sprintf("fid_%d_%d", user.ID, pm.id)
				s.files[tok+":"+fid] = pm.blob
				tgPM.Document = &tgDocument{FileID: fid, FileSize: int64(len(pm.blob))}
			}
			ch.PinnedMessage = tgPM
		}
		s.mu.Unlock()
		s.writeOK(w, ch)

	case "getFile":
		m := readJSON()
		fid := fmt.Sprint(m["file_id"])
		s.mu.Lock()
		data, ok := s.files[tok+":"+fid]
		if !ok {
			s.mu.Unlock()
			s.writeErr(w, 400, "Bad Request: wrong file_id", 0)
			return
		}
		fpath := fmt.Sprintf("docs/%s.bin", fid)
		s.filePaths[fpath] = data
		s.mu.Unlock()
		s.writeOK(w, tgFile{FileID: fid, FilePath: fpath, FileSize: int64(len(data))})

	case "getUpdates":
		m := readJSON()
		var offset int64
		if offF, ok := m["offset"].(float64); ok {
			offset = int64(offF)
		}
		s.mu.Lock()
		q := s.updates[tok]
		var out []tgUpdate
		if offset == -1 {
			s.flushCount[tok]++
			if len(q) > 0 {
				out = []tgUpdate{q[len(q)-1]}
			}
		} else {
			for _, u := range q {
				if u.UpdateID >= offset {
					out = append(out, u)
				}
			}
		}
		s.mu.Unlock()
		if len(out) == 0 {
			// Short simulated long-poll pause so tight loops don't spin CPU.
			select {
			case <-r.Context().Done():
				return
			case <-time.After(15 * time.Millisecond):
			}
		}
		s.writeOK(w, out)

	default:
		s.writeErr(w, 404, "unknown method "+method, 0)
	}
}

func newChaosPool(t *testing.T, srvURL string, chatID int64) *BotPool {
	t.Helper()
	pool, err := NewBotPool(context.Background(), Config{
		Tokens:       chaosTokens,
		ChatID:       chatID,
		BaseURL:      srvURL,
		PerBotPerMin: 60000, // fast unit-test rate limiters
	})
	if err != nil {
		t.Fatalf("NewBotPool failed: %v", err)
	}
	return pool
}

func TestChaosBotIsolationAndSplitBrainLoadManifest(t *testing.T) {
	ctx := context.Background()
	const chatID int64 = -100999
	srv, fake := newStrictChaosTGServer(chatID)
	defer srv.Close()

	pool := newChaosPool(t, srv.URL, chatID)

	// 1. Verify strict bot-to-bot isolation: Bot 2 cannot forward/pin/delete Bot 1's message.
	msg1, err := pool.bots[0].client.sendMessage(ctx, chatID, 11, "owned-by-bot-1")
	if err != nil {
		t.Fatalf("bot1 sendMessage: %v", err)
	}
	if _, err := pool.bots[1].client.forwardMessage(ctx, chatID, chatID, msg1.MessageID, 11); !isMessageNotFoundErr(err) {
		t.Fatalf("expected bot isolation 400 on forwardMessage, got %v", err)
	}
	if err := pool.bots[1].client.pinChatMessage(ctx, chatID, msg1.MessageID); err == nil {
		t.Fatalf("expected bot isolation 400 on pinChatMessage")
	}
	if err := pool.bots[1].client.deleteMessage(ctx, chatID, msg1.MessageID); !isMessageNotFoundErr(err) {
		t.Fatalf("expected bot isolation 400 on deleteMessage, got %v", err)
	}

	// 2. Split-brain LoadManifest:
	//    Bot 1 has pinned manifest (Epoch=5, Seq=1, MsgID=100)
	//    Bot 2 has stale pinned manifest (Epoch=4, Seq=99, MsgID=500)
	//    LoadManifest MUST pick Epoch 5 (MsgID=100) despite lower MsgID!
	epoch5Bytes := []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":5,"seq":1,"safe_scan_from":90}`)
	stale4Bytes := []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":4,"seq":99,"safe_scan_from":490}`)

	fake.mu.Lock()
	fake.msgs[100] = &chaosMsg{id: 100, topicID: 11, ownerID: 2001, text: string(epoch5Bytes)}
	fake.botPins[2001] = 100
	fake.msgs[500] = &chaosMsg{id: 500, topicID: 11, ownerID: 2002, text: string(stale4Bytes)}
	fake.botPins[2002] = 500
	fake.nextMsgID = 500
	fake.mu.Unlock()

	gotData, gotRef, err := pool.LoadManifest(ctx)
	if err != nil {
		t.Fatalf("LoadManifest failed: %v", err)
	}
	if gotRef.MsgID != 100 || !bytes.Equal(gotData, epoch5Bytes) {
		t.Fatalf("Split-brain LoadManifest picked wrong manifest: ref=%+v data=%s (want Epoch=5 MsgID=100)", gotRef, string(gotData))
	}

	// 3. PinManifest + LoadManifest with >4096 UTF-16 document manifest under strict isolation.
	bigManifest := fmt.Sprintf(`{"_tgdb":"tgdb_ckpt_v1","epoch":6,"seq":1,"pad":"%s"}`, strings.Repeat("M", transport.MaxTextUTF16Units+200))
	mRef, err := pool.PinManifest(ctx, 11, []byte(bigManifest))
	if err != nil {
		t.Fatalf("PinManifest doc failed: %v", err)
	}
	if !mRef.IsDoc {
		t.Fatalf("expected document manifest for >4096 UTF-16")
	}
	loadedDoc, loadedRef, err := pool.LoadManifest(ctx)
	if err != nil {
		t.Fatalf("LoadManifest doc failed: %v", err)
	}
	if loadedRef.MsgID != mRef.MsgID || string(loadedDoc) != bigManifest {
		t.Fatalf("LoadManifest doc mismatch: ref=%+v len=%d want=%d", loadedRef, len(loadedDoc), len(bigManifest))
	}
}

func TestChaosScanGap429StormAndPersistent500(t *testing.T) {
	ctx := context.Background()
	const chatID int64 = -100999
	srv, fake := newStrictChaosTGServer(chatID)
	defer srv.Close()

	pool := newChaosPool(t, srv.URL, chatID)

	// Send 8 messages spread across all 4 bots (2 per bot) under strict isolation.
	var wantMsgIDs []int64
	var bot1FirstMsg int64
	for i := 0; i < 8; i++ {
		payload := []byte(fmt.Sprintf(`{"_t":"items","_id":"r%d","_v":1,"d":{"n":%d}}`, i, i))
		ref, err := pool.PutRow(ctx, 11, payload, "")
		if err != nil {
			t.Fatalf("PutRow %d failed: %v", i, err)
		}
		wantMsgIDs = append(wantMsgIDs, ref.MsgID)
		if ref.BotID == 2001 && bot1FirstMsg == 0 {
			bot1FirstMsg = ref.MsgID
		}
	}
	if bot1FirstMsg == 0 {
		t.Fatalf("expected bot 1 (2001) to own at least one message")
	}

	// 1. 429 Storm during ScanGap: inject Retry-After: 1 on 2 bots!
	//    ScanGap MUST retry and recover 100% of all 8 messages (never silently drop!).
	fake.mu.Lock()
	fake.fail429RetrySec = 1
	fake.fail429Count[chaosTokens[0]+":forwardMessage"] = 2
	fake.fail429Count[chaosTokens[2]+":forwardMessage"] = 2
	fake.mu.Unlock()

	msgs, head, err := pool.ScanGap(ctx, 11, 0)
	if err != nil {
		t.Fatalf("ScanGap under 429 storm failed: %v", err)
	}
	// Note: ScanGap skips when fromMsgID <= 0; verify scanning from firstMsg-1?
	// Wait: let's pass fromMsgID = 1? No, first msg has MsgID=1, so let's test with a base marker msg first!
	_ = msgs
	_ = head

	// Wait — PutRow started at MsgID=1, and ScanGap returns nil when fromMsgID <= 0!
	// Let's insert a base checkpoint marker at MsgID=1, then 8 gap messages at MsgID=2..9!
	srv2, fake2 := newStrictChaosTGServer(chatID)
	defer srv2.Close()
	pool2 := newChaosPool(t, srv2.URL, chatID)

	baseRef, err := pool2.PutRow(ctx, 11, []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":1}`), "")
	if err != nil {
		t.Fatalf("base PutRow: %v", err)
	}
	wantByID := make(map[int64]string)
	var owner1Msg int64
	for i := 0; i < 8; i++ {
		text := fmt.Sprintf(`{"_t":"items","_id":"r%d","_v":1,"d":{"n":%d}}`, i, i)
		ref, err := pool2.PutRow(ctx, 11, []byte(text), "")
		if err != nil {
			t.Fatalf("PutRow %d: %v", i, err)
		}
		wantByID[ref.MsgID] = text
		if ref.BotID == 2001 && owner1Msg == 0 {
			owner1Msg = ref.MsgID
		}
	}

	fake2.mu.Lock()
	fake2.fail429RetrySec = 1
	fake2.fail429Count[chaosTokens[0]+":forwardMessage"] = 1
	fake2.fail429Count[chaosTokens[1]+":forwardMessage"] = 1
	fake2.mu.Unlock()

	gotMsgs, head2, err := pool2.ScanGap(ctx, 11, baseRef.MsgID)
	if err != nil {
		t.Fatalf("ScanGap under 429 storm returned error: %v", err)
	}
	if len(gotMsgs) != len(wantByID) {
		t.Fatalf("ScanGap under 429 storm dropped messages! got=%d want=%d head=%d", len(gotMsgs), len(wantByID), head2)
	}
	for i, rm := range gotMsgs {
		if i > 0 && gotMsgs[i-1].MsgID >= rm.MsgID {
			t.Fatalf("ScanGap messages not strictly ascending: %d >= %d", gotMsgs[i-1].MsgID, rm.MsgID)
		}
		if wantText, ok := wantByID[rm.MsgID]; !ok || rm.Text != wantText {
			t.Fatalf("ScanGap msg %d mismatch: got=%q want=%q", rm.MsgID, rm.Text, wantText)
		}
	}

	// 2. Persistent 500 on Bot 1 for owner1Msg (while Bots 2, 3, 4 return 400 not found under strict isolation!).
	//    ScanGap MUST return a loud error and NEVER silently swallow the 500!
	fake2.mu.Lock()
	fake2.persist500[fmt.Sprintf("%s:forwardMessage:%d", chaosTokens[0], owner1Msg)] = true
	fake2.mu.Unlock()

	_, _, err = pool2.ScanGap(ctx, 11, baseRef.MsgID)
	if err == nil {
		t.Fatalf("ScanGap SILENTLY DROPPED msg %d on persistent 500 (expected loud error!)", owner1Msg)
	}
	if !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected 500 error from ScanGap, got: %v", err)
	}
}

func TestChaosWatchExternalRevokedLeaderFailoverAndFilters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const targetChatID int64 = -100999
	const foreignChatID int64 = -100777

	srv, fake := newStrictChaosTGServer(targetChatID)
	defer srv.Close()

	// Pre-populate stale update on bots[0] with HIGH update_id=5000 (tests offset reset on failover!).
	fake.mu.Lock()
	fake.updates[chaosTokens[0]] = []tgUpdate{
		{
			UpdateID: 5000,
			Message: &tgMessage{
				MessageID: 1,
				Chat:      &tgChatRef{ID: targetChatID},
				PinnedMessage: &tgMessage{
					MessageID: 1,
					Text:      "stale-preboot-pin",
				},
			},
		},
	}
	// Pre-populate stale update on bots[1] with LOW update_id=5.
	fake.updates[chaosTokens[1]] = []tgUpdate{
		{
			UpdateID: 5,
			Message: &tgMessage{
				MessageID: 2,
				Chat:      &tgChatRef{ID: targetChatID},
				PinnedMessage: &tgMessage{
					MessageID: 2,
					Text:      "stale-bot2-pin",
				},
			},
		},
	}
	fake.mu.Unlock()

	pool := newChaosPool(t, srv.URL, targetChatID)
	evCh, err := pool.WatchExternal(ctx)
	if err != nil {
		t.Fatalf("WatchExternal failed: %v", err)
	}

	// Wait until leader bots[0] has flushed stale update 5000.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fake.mu.Lock()
		flushed0 := fake.flushCount[chaosTokens[0]]
		fake.mu.Unlock()
		if flushed0 > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Revoke bots[0] (401 Unauthorized) while WatchExternal is running!
	fake.mu.Lock()
	fake.revoked[chaosTokens[0]] = true
	fake.mu.Unlock()

	// Wait until WatchExternal fails over to bots[1] and flushes bots[1]'s stale update 5.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fake.mu.Lock()
		flushed1 := fake.flushCount[chaosTokens[1]]
		fake.mu.Unlock()
		if flushed1 > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Now enqueue 2 live updates on bots[1] with low update_ids (6 & 7, much lower than bots[0]'s 5000!):
	//   - update 6: foreign chat ID (-100777) -> MUST be ignored!
	//   - update 7: target chat ID (-100999) with document manifest Caption="tgdb_ckpt_v1" -> MUST be surfaced!
	fake.mu.Lock()
	fake.updates[chaosTokens[1]] = append(fake.updates[chaosTokens[1]],
		tgUpdate{
			UpdateID: 6,
			Message: &tgMessage{
				MessageID: 50,
				Chat:      &tgChatRef{ID: foreignChatID},
				PinnedMessage: &tgMessage{
					MessageID: 50,
					Text:      "foreign-chat-pin-MUST-BE-IGNORED",
				},
			},
		},
		tgUpdate{
			UpdateID: 7,
			Message: &tgMessage{
				MessageID: 51,
				Chat:      &tgChatRef{ID: targetChatID},
				PinnedMessage: &tgMessage{
					MessageID:       51,
					MessageThreadID: 11,
					Text:            "",
					Caption:         "tgdb_ckpt_v1",
					Document:        &tgDocument{FileID: "doc_manifest_1", FileName: "manifest.json"},
				},
			},
		},
	)
	fake.mu.Unlock()

	select {
	case ev := <-evCh:
		if ev.ChatID != targetChatID {
			t.Fatalf("WatchExternal leaked foreign chat event: %+v", ev)
		}
		if ev.MsgID != 51 || ev.Caption != "tgdb_ckpt_v1" {
			t.Fatalf("expected doc manifest pin (MsgID=51 Caption=tgdb_ckpt_v1), got: %+v", ev)
		}
	case <-time.After(6 * time.Second):
		t.Fatalf("timed out waiting for WatchExternal failover to bots[1] and doc Caption event")
	}

	// Verify bots[0] is now marked unhealthy/revoked in BotStats.
	stats := pool.BotStats()
	if stats[0].Healthy {
		t.Fatalf("expected bots[0] to be marked revoked/unhealthy after 401")
	}
}

func TestChaosStreamingMultipart2MBAndTokenScrubOnTCPDrop(t *testing.T) {
	ctx := context.Background()
	const chatID int64 = -100999
	srv, fake := newStrictChaosTGServer(chatID)
	defer srv.Close()

	pool := newChaosPool(t, srv.URL, chatID)

	// 1. Streaming multipart 2 MB upload + download round-trip.
	blob := make([]byte, 2*1024*1024)
	if _, err := rand.Read(blob); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	wantHash := sha256.Sum256(blob)

	ref, err := pool.UploadBlob(ctx, 11, "large_shard_2mb.bin", bytes.NewReader(blob), "shard-2mb")
	if err != nil {
		t.Fatalf("UploadBlob 2MB failed: %v", err)
	}
	if !ref.IsDoc || ref.FileID == "" {
		t.Fatalf("unexpected UploadBlob ref: %+v", ref)
	}

	rc, err := pool.DownloadBlob(ctx, ref)
	if err != nil {
		t.Fatalf("DownloadBlob 2MB failed: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll 2MB failed: %v", err)
	}
	gotHash := sha256.Sum256(got)
	if gotHash != wantHash || len(got) != len(blob) {
		t.Fatalf("2MB blob mismatch: len=%d want=%d hashMatch=%v", len(got), len(blob), gotHash == wantHash)
	}

	assertTokenScrubbed := func(label string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected error on dropped TCP connection, got nil", label)
		}
		msg := err.Error()
		for _, tok := range chaosTokens {
			if strings.Contains(msg, tok) || strings.Contains(msg, "SECRET_") {
				t.Fatalf("%s: BOT TOKEN LEAKED IN ERROR: %s", label, msg)
			}
		}
	}

	// 2. Dropped TCP connection on JSON API call (sendMessage).
	fake.mu.Lock()
	fake.dropTCPMethod["sendMessage"] = true
	fake.mu.Unlock()
	_, err = pool.PutRow(ctx, 11, []byte(`{"_t":"t","_id":"1"}`), "")
	assertTokenScrubbed("sendMessage TCP drop", err)
	fake.mu.Lock()
	delete(fake.dropTCPMethod, "sendMessage")
	fake.mu.Unlock()

	// 3. Dropped TCP connection on streaming 2 MB multipart upload (sendDocument).
	fake.mu.Lock()
	fake.dropTCPMethod["sendDocument"] = true
	fake.mu.Unlock()
	_, err = pool.UploadBlob(ctx, 11, "dropped_2mb.bin", bytes.NewReader(blob), "drop")
	assertTokenScrubbed("sendDocument 2MB TCP drop", err)
	fake.mu.Lock()
	delete(fake.dropTCPMethod, "sendDocument")
	fake.mu.Unlock()

	// 4. Dropped TCP connection on file download (/file/bot<TOK>/...).
	fake.mu.Lock()
	fake.dropTCPDownloads = true
	fake.mu.Unlock()
	_, err = pool.DownloadBlob(ctx, ref)
	assertTokenScrubbed("downloadFile TCP drop", err)
	fake.mu.Lock()
	fake.dropTCPDownloads = false
	fake.mu.Unlock()
}

// TestChaosTelegramDualInstanceSplitBrainWatchExternal verifies that when Instance B
// pins a higher-Epoch manifest via BotPool, Instance A's WatchExternal surfaces the
// EventPinChanged with the Epoch N+1 manifest, and LoadManifest ranks Epoch N+1 highest.
func TestChaosTelegramDualInstanceSplitBrainWatchExternal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const chatID int64 = -100999
	srv, fake := newStrictChaosTGServer(chatID)
	defer srv.Close()

	// Instance A uses all 4 bots; Instance B shares the supergroup with bots[2..3].
	poolA := newChaosPool(t, srv.URL, chatID)
	poolB, err := NewBotPool(ctx, Config{
		Tokens:       chaosTokens[2:],
		ChatID:       chatID,
		BaseURL:      srv.URL,
		PerBotPerMin: 60000,
	})
	if err != nil {
		t.Fatalf("NewBotPool B: %v", err)
	}

	// Instance A pins Epoch 1 manifest.
	m1 := []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":1,"seq":1,"safe_scan_from":1}`)
	if _, err := poolA.PinManifest(ctx, 11, m1); err != nil {
		t.Fatalf("poolA.PinManifest: %v", err)
	}

	// Start WatchExternal on Instance A and wait for initial stale flush.
	evCh, err := poolA.WatchExternal(ctx)
	if err != nil {
		t.Fatalf("poolA.WatchExternal: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fake.mu.Lock()
		flushed := fake.flushCount[chaosTokens[0]]
		fake.mu.Unlock()
		if flushed > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Instance B takes over and pins Epoch 2 manifest!
	m2 := []byte(`{"_tgdb":"tgdb_ckpt_v1","epoch":2,"seq":1,"safe_scan_from":5}`)
	ref2, err := poolB.PinManifest(ctx, 11, m2)
	if err != nil {
		t.Fatalf("poolB.PinManifest: %v", err)
	}

	// Instance A's WatchExternal MUST surface Instance B's Epoch 2 pin event!
	select {
	case ev := <-evCh:
		if ev.Type != transport.EventPinChanged || ev.MsgID != ref2.MsgID || !strings.Contains(ev.Text, `"epoch":2`) {
			t.Fatalf("unexpected WatchExternal split-brain event: %+v", ev)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("timed out waiting for Instance A WatchExternal to see Instance B's Epoch 2 pin")
	}

	// Instance A's LoadManifest across all 4 bots MUST return Epoch 2 (not stale Epoch 1)!
	gotData, gotRef, err := poolA.LoadManifest(ctx)
	if err != nil {
		t.Fatalf("poolA.LoadManifest: %v", err)
	}
	if gotRef.MsgID != ref2.MsgID || !bytes.Equal(gotData, m2) {
		t.Fatalf("poolA.LoadManifest returned stale manifest: ref=%+v data=%s", gotRef, string(gotData))
	}
}
