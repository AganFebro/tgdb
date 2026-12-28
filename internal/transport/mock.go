package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"tgdb/internal/types"
)

type mockBot struct {
	id            int64
	username      string
	alive         bool
	totalRequests uint64
	rateLimits    uint64
	errCount      uint64
}

type mockMsg struct {
	msgID   int64
	topicID int64
	botID   int64
	text    string
	caption string
	isDoc   bool
	fileID  string
	blob    []byte
	deleted bool
}

// MockTransport is a realistic in-memory multi-bot Telegram Supergroup simulator.
// It models numeric BotIDs, per-bot file_id ownership, 4096 UTF-16 overflow,
// hybrid edit + CoW re-home, global pin semantics, ScanGap, and fault injection.
type MockTransport struct {
	mu           sync.RWMutex
	bots         []*mockBot
	rr           atomic.Uint64
	nextTopicID  int64
	nextMsgID    int64
	topics       map[int64]string
	msgs         map[int64]*mockMsg
	pinnedMsgID  int64
	maxBlobBytes int
	extCh        chan ExternalEvent

	// Fault injection hooks for deterministic tests
	failNextWrites int
	failErr        error
}

// NewMockTransport creates a MockTransport simulating numBots bots (default 3 if <= 0).
func NewMockTransport(numBots int) *MockTransport {
	if numBots <= 0 {
		numBots = 3
	}
	bots := make([]*mockBot, numBots)
	for i := 0; i < numBots; i++ {
		bots[i] = &mockBot{
			id:       int64(7000000001 + i),
			username: fmt.Sprintf("tgdb_mock_bot_%d", i+1),
			alive:    true,
		}
	}
	return &MockTransport{
		bots:         bots,
		nextTopicID:  100,
		nextMsgID:    1,
		topics:       make(map[int64]string),
		msgs:         make(map[int64]*mockMsg),
		maxBlobBytes: SafeBotAPIMaxBlobBytes,
		extCh:        make(chan ExternalEvent, 64),
	}
}

func (m *MockTransport) Name() string      { return "mock" }
func (m *MockTransport) MaxBlobBytes() int { return m.maxBlobBytes }

func (m *MockTransport) BotStats() []types.BotStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]types.BotStats, len(m.bots))
	for i, b := range m.bots {
		out[i] = types.BotStats{
			BotID:         b.id,
			Username:      b.username,
			Healthy:       b.alive,
			TotalRequests: b.totalRequests,
			RateLimitHits: b.rateLimits,
			Errors:        b.errCount,
		}
	}
	return out
}

// KillBot simulates revoking or banning a bot in the pool (for chaos tests).
func (m *MockTransport) KillBot(botID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, b := range m.bots {
		if b.id == botID {
			b.alive = false
		}
	}
}

// ReviveBot re-enables a previously killed bot.
func (m *MockTransport) ReviveBot(botID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, b := range m.bots {
		if b.id == botID {
			b.alive = true
		}
	}
}

// FailNextWrites causes the next n write calls to return err.
func (m *MockTransport) FailNextWrites(n int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNextWrites = n
	m.failErr = err
}

// ClobberPin simulates a human pinning an unrelated message in the supergroup.
func (m *MockTransport) ClobberPin(topicID int64, text string) int64 {
	m.mu.Lock()
	m.nextMsgID++
	id := m.nextMsgID
	m.msgs[id] = &mockMsg{
		msgID:   id,
		topicID: topicID,
		botID:   999999, // human user
		text:    text,
	}
	m.pinnedMsgID = id
	m.mu.Unlock()

	select {
	case m.extCh <- ExternalEvent{Type: EventPinChanged, MsgID: id, TopicID: topicID, Text: text}:
	default:
	}
	return id
}

// MessageCount returns the number of non-deleted messages currently stored.
func (m *MockTransport) MessageCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c := 0
	for _, msg := range m.msgs {
		if !msg.deleted {
			c++
		}
	}
	return c
}

func (m *MockTransport) pickHealthyBotLocked() (*mockBot, error) {
	n := len(m.bots)
	start := int(m.rr.Add(1)) % n
	for i := 0; i < n; i++ {
		b := m.bots[(start+i)%n]
		if b.alive {
			b.totalRequests++
			return b, nil
		}
	}
	return nil, errors.New("mock transport: no healthy bots available")
}

func (m *MockTransport) findBotLocked(botID int64) *mockBot {
	for _, b := range m.bots {
		if b.id == botID {
			return b
		}
	}
	return nil
}

func (m *MockTransport) consumeFaultLocked() error {
	if m.failNextWrites > 0 {
		m.failNextWrites--
		if m.failErr != nil {
			return m.failErr
		}
		return types.ErrRateLimited
	}
	return nil
}

func (m *MockTransport) CreateTopic(ctx context.Context, name string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.pickHealthyBotLocked(); err != nil {
		return 0, err
	}
	m.nextTopicID++
	id := m.nextTopicID
	m.topics[id] = name
	return id, nil
}

func (m *MockTransport) DeleteTopic(ctx context.Context, topicID int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.pickHealthyBotLocked(); err != nil {
		return err
	}
	delete(m.topics, topicID)
	for _, msg := range m.msgs {
		if msg.topicID == topicID {
			msg.deleted = true
		}
	}
	return nil
}

func (m *MockTransport) PutRow(ctx context.Context, topicID int64, payload []byte, caption string) (types.RowRef, error) {
	if err := ctx.Err(); err != nil {
		return types.RowRef{}, err
	}
	if len(payload) > m.maxBlobBytes {
		return types.RowRef{}, types.ErrPayloadTooLarge
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.consumeFaultLocked(); err != nil {
		return types.RowRef{}, err
	}
	bot, err := m.pickHealthyBotLocked()
	if err != nil {
		return types.RowRef{}, err
	}

	m.nextMsgID++
	msgID := m.nextMsgID
	text := string(payload)
	isDoc := UTF16Len(text) > MaxTextUTF16Units

	mm := &mockMsg{
		msgID:   msgID,
		topicID: topicID,
		botID:   bot.id,
		isDoc:   isDoc,
	}
	ref := types.RowRef{
		TopicID: topicID,
		MsgID:   msgID,
		BotID:   bot.id,
		IsDoc:   isDoc,
	}
	if isDoc {
		mm.caption = caption
		mm.blob = append([]byte(nil), payload...)
		mm.fileID = fmt.Sprintf("bot%d_file_%d", bot.id, msgID)
		ref.FileID = mm.fileID
	} else {
		mm.text = text
	}
	m.msgs[msgID] = mm
	return ref, nil
}

func (m *MockTransport) UpdateRow(ctx context.Context, ref types.RowRef, payload []byte, caption string) (types.RowRef, bool, error) {
	if err := ctx.Err(); err != nil {
		return types.RowRef{}, false, err
	}
	if len(payload) > m.maxBlobBytes {
		return types.RowRef{}, false, types.ErrPayloadTooLarge
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.consumeFaultLocked(); err != nil {
		return types.RowRef{}, false, err
	}

	text := string(payload)
	wantDoc := UTF16Len(text) > MaxTextUTF16Units

	orig, exists := m.msgs[ref.MsgID]
	owner := m.findBotLocked(ref.BotID)

	// Fast path: owner bot alive, message exists, and storage class unchanged (text<->text or doc<->doc).
	if exists && !orig.deleted && owner != nil && owner.alive && orig.botID == ref.BotID && orig.isDoc == wantDoc {
		owner.totalRequests++
		if wantDoc {
			orig.caption = caption
			orig.blob = append([]byte(nil), payload...)
			orig.fileID = fmt.Sprintf("bot%d_file_%d_v%d", owner.id, orig.msgID, time.Now().UnixNano())
			newRef := ref
			newRef.FileID = orig.fileID
			return newRef, false, nil
		}
		orig.text = text
		return ref, false, nil
	}

	// Copy-on-Write re-home via any healthy bot.
	bot, err := m.pickHealthyBotLocked()
	if err != nil {
		return types.RowRef{}, false, err
	}
	m.nextMsgID++
	newMsgID := m.nextMsgID
	mm := &mockMsg{
		msgID:   newMsgID,
		topicID: ref.TopicID,
		botID:   bot.id,
		isDoc:   wantDoc,
	}
	newRef := types.RowRef{
		TopicID: ref.TopicID,
		MsgID:   newMsgID,
		BotID:   bot.id,
		IsDoc:   wantDoc,
	}
	if wantDoc {
		mm.caption = caption
		mm.blob = append([]byte(nil), payload...)
		mm.fileID = fmt.Sprintf("bot%d_file_%d", bot.id, newMsgID)
		newRef.FileID = mm.fileID
	} else {
		mm.text = text
	}
	m.msgs[newMsgID] = mm
	return newRef, true, nil
}

func (m *MockTransport) DeleteRow(ctx context.Context, ref types.RowRef) error {
	return m.DeleteMessages(ctx, []int64{ref.MsgID})
}

func (m *MockTransport) DeleteMessages(ctx context.Context, msgIDs []int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(msgIDs) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.pickHealthyBotLocked(); err != nil {
		return err
	}
	for _, id := range msgIDs {
		if mm, ok := m.msgs[id]; ok {
			mm.deleted = true
		}
	}
	return nil
}

func (m *MockTransport) FetchPayload(ctx context.Context, ref types.RowRef) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mm, ok := m.msgs[ref.MsgID]
	if !ok || mm.deleted {
		return nil, types.ErrNotFound
	}
	// Simulate owner bot fast path vs cross-bot forward rescue.
	owner := m.findBotLocked(ref.BotID)
	if owner != nil && owner.alive {
		owner.totalRequests++
	} else {
		if _, err := m.pickHealthyBotLocked(); err != nil {
			return nil, err
		}
	}
	if mm.isDoc {
		return append([]byte(nil), mm.blob...), nil
	}
	return []byte(mm.text), nil
}

func (m *MockTransport) UploadBlob(ctx context.Context, topicID int64, name string, r io.Reader, caption string) (types.RowRef, error) {
	if err := ctx.Err(); err != nil {
		return types.RowRef{}, err
	}
	limited := io.LimitReader(r, int64(m.maxBlobBytes)+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return types.RowRef{}, err
	}
	if len(data) > m.maxBlobBytes {
		return types.RowRef{}, types.ErrPayloadTooLarge
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.consumeFaultLocked(); err != nil {
		return types.RowRef{}, err
	}
	bot, err := m.pickHealthyBotLocked()
	if err != nil {
		return types.RowRef{}, err
	}
	m.nextMsgID++
	msgID := m.nextMsgID
	fileID := fmt.Sprintf("bot%d_blob_%d_%s", bot.id, msgID, name)
	m.msgs[msgID] = &mockMsg{
		msgID:   msgID,
		topicID: topicID,
		botID:   bot.id,
		caption: caption,
		isDoc:   true,
		fileID:  fileID,
		blob:    data,
	}
	return types.RowRef{
		TopicID: topicID,
		MsgID:   msgID,
		BotID:   bot.id,
		FileID:  fileID,
		IsDoc:   true,
	}, nil
}

func (m *MockTransport) DownloadBlob(ctx context.Context, ref types.RowRef) (io.ReadCloser, error) {
	b, err := m.FetchPayload(ctx, ref)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (m *MockTransport) PinManifest(ctx context.Context, sysTopicID int64, manifest []byte) (types.RowRef, error) {
	ref, err := m.PutRow(ctx, sysTopicID, manifest, "tgdb_ckpt_v1")
	if err != nil {
		return types.RowRef{}, err
	}
	m.mu.Lock()
	m.pinnedMsgID = ref.MsgID
	m.mu.Unlock()
	return ref, nil
}

func (m *MockTransport) LoadManifest(ctx context.Context) ([]byte, types.RowRef, error) {
	if err := ctx.Err(); err != nil {
		return nil, types.RowRef{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.pickHealthyBotLocked(); err != nil {
		return nil, types.RowRef{}, err
	}
	if m.pinnedMsgID == 0 {
		return nil, types.RowRef{}, types.ErrNotFound
	}
	mm, ok := m.msgs[m.pinnedMsgID]
	if !ok || mm.deleted {
		return nil, types.RowRef{}, types.ErrNotFound
	}
	ref := types.RowRef{
		TopicID: mm.topicID,
		MsgID:   mm.msgID,
		BotID:   mm.botID,
		FileID:  mm.fileID,
		IsDoc:   mm.isDoc,
	}
	if mm.isDoc {
		return append([]byte(nil), mm.blob...), ref, nil
	}
	return []byte(mm.text), ref, nil
}

func (m *MockTransport) ScanGap(ctx context.Context, sysTopicID int64, fromMsgID int64) ([]RawMessage, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.pickHealthyBotLocked(); err != nil {
		return nil, 0, err
	}
	head := m.nextMsgID
	ids := make([]int64, 0)
	for id, mm := range m.msgs {
		if id > fromMsgID && !mm.deleted {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]RawMessage, 0, len(ids))
	for _, id := range ids {
		mm := m.msgs[id]
		// Simulate forwardMessage stripping TopicID so recovery truly relies on _t in envelope/caption!
		out = append(out, RawMessage{
			MsgID:   mm.msgID,
			BotID:   mm.botID,
			TopicID: 0,
			Text:    mm.text,
			Caption: mm.caption,
			FileID:  mm.fileID,
			IsDoc:   mm.isDoc,
		})
	}
	return out, head, nil
}

func (m *MockTransport) WatchExternal(ctx context.Context) (<-chan ExternalEvent, error) {
	out := make(chan ExternalEvent, 32)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-m.extCh:
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}
