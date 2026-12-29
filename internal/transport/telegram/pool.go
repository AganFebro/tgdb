package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"tgdb/internal/transport"
	"tgdb/internal/types"
)

const maxTrackedMsgOwners = 50000

// Config configures the Telegram Multi-Bot API Transport.
type Config struct {
	Tokens       []string
	ChatID       int64
	BaseURL      string // defaults to https://api.telegram.org (set to local Bot API server for 2GB blobs)
	MaxBlobBytes int    // defaults to 15 MB (safe under standard Bot API 20 MB getFile limit)
	PerBotPerMin float64
	HTTPClient   *http.Client
	Logger       *slog.Logger
}

type poolBot struct {
	id            int64
	username      string
	client        *botClient
	chatLimiter   *rate.Limiter
	globalLimiter *rate.Limiter

	mu               sync.Mutex
	quarantinedUntil time.Time
	revoked          bool
	totalRequests    uint64
	rateLimitHits    uint64
	errors           uint64
}

func (b *poolBot) isAvailable(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.revoked && now.After(b.quarantinedUntil)
}

func (b *poolBot) recordResult(err error) (retryAfter time.Duration, is429 bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.totalRequests++
	if err == nil {
		return 0, false
	}
	var ae *APIError
	if errors.As(err, &ae) {
		switch ae.Code {
		case 429:
			b.rateLimitHits++
			wait := time.Duration(ae.RetryAfter+1) * time.Second
			if wait < 2*time.Second {
				wait = 2 * time.Second
			}
			b.quarantinedUntil = time.Now().Add(wait)
			return wait, true
		case 401:
			b.revoked = true
			b.errors++
			return 0, false
		}
	}
	b.errors++
	return 0, false
}

// BotPool implements transport.Transport across 1..N Telegram bots in a single Supergroup.
type BotPool struct {
	chatID       int64
	maxBlobBytes int
	logger       *slog.Logger

	bots     []*poolBot
	botsByID map[int64]*poolBot

	ownersMu  sync.RWMutex
	msgOwners map[int64]int64 // bounded msgID -> owner botID map
	rr        atomic.Uint64

	// Supergroup-wide AIMD adaptive write governor.
	govMu        sync.Mutex
	groupLimiter *rate.Limiter
	groupRate    float64
	maxGroupRate float64
	recent429s   []time.Time
}

func newPooledHTTPClients(numBots int, custom *http.Client) (apiHC, streamHC *http.Client) {
	if custom != nil {
		return custom, custom
	}
	tr := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          max(32, numBots*8),
		MaxIdleConnsPerHost:   max(16, numBots*4),
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	apiHC = &http.Client{Transport: tr, Timeout: 30 * time.Second}
	streamHC = &http.Client{Transport: tr, Timeout: 0} // ctx-governed streaming & long-poll
	return apiHC, streamHC
}

// NewBotPool validates all bot tokens via getMe in parallel and initializes the rate-limited BotPool.
func NewBotPool(ctx context.Context, cfg Config) (*BotPool, error) {
	if len(cfg.Tokens) == 0 {
		return nil, errors.New("telegram: at least one bot token is required")
	}
	if cfg.ChatID == 0 {
		return nil, errors.New("telegram: chat_id is required")
	}
	if cfg.MaxBlobBytes <= 0 {
		cfg.MaxBlobBytes = transport.SafeBotAPIMaxBlobBytes
	}
	if cfg.PerBotPerMin <= 0 {
		cfg.PerBotPerMin = 18.0
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	apiHC, streamHC := newPooledHTTPClients(len(cfg.Tokens), cfg.HTTPClient)

	type initRes struct {
		idx int
		bot *poolBot
		err error
	}
	resCh := make(chan initRes, len(cfg.Tokens))
	for i, tok := range cfg.Tokens {
		go func(idx int, token string) {
			cl := newBotClient(token, cfg.BaseURL, apiHC, streamHC)
			u, err := cl.getMe(ctx)
			if err != nil {
				resCh <- initRes{idx: idx, err: fmt.Errorf("bot[%d] getMe: %w", idx, err)}
				return
			}
			pb := &poolBot{
				id:            u.ID,
				username:      u.Username,
				client:        cl,
				chatLimiter:   rate.NewLimiter(rate.Limit(cfg.PerBotPerMin/60.0), 5),
				globalLimiter: rate.NewLimiter(rate.Limit(25.0), 10),
			}
			resCh <- initRes{idx: idx, bot: pb}
		}(i, tok)
	}

	bots := make([]*poolBot, len(cfg.Tokens))
	botsByID := make(map[int64]*poolBot, len(cfg.Tokens))
	var errs []error
	for range cfg.Tokens {
		r := <-resCh
		if r.err != nil {
			errs = append(errs, r.err)
			continue
		}
		bots[r.idx] = r.bot
	}
	var healthy []*poolBot
	for _, b := range bots {
		if b != nil {
			if _, dup := botsByID[b.id]; !dup {
				botsByID[b.id] = b
				healthy = append(healthy, b)
			}
		}
	}
	if len(healthy) == 0 {
		return nil, fmt.Errorf("telegram: no bots initialized: %v", errors.Join(errs...))
	}

	// Cap aggregate supergroup write rate sensibly (prevent linear scaling past Telegram's shared group ceiling).
	maxRate := float64(len(healthy)) * (cfg.PerBotPerMin / 60.0)
	if cfg.PerBotPerMin <= 30 && maxRate > 2.0 {
		maxRate = 2.0
	}
	if maxRate < 0.3 {
		maxRate = 0.3
	}
	pool := &BotPool{
		chatID:       cfg.ChatID,
		maxBlobBytes: cfg.MaxBlobBytes,
		logger:       cfg.Logger,
		bots:         healthy,
		botsByID:     botsByID,
		msgOwners:    make(map[int64]int64, 1024),
		groupRate:    maxRate,
		maxGroupRate: maxRate,
		groupLimiter: rate.NewLimiter(rate.Limit(maxRate), max(5, len(healthy)*2)),
	}
	return pool, nil
}

func (p *BotPool) Name() string      { return "telegram-bot-pool" }
func (p *BotPool) MaxBlobBytes() int { return p.maxBlobBytes }

func (p *BotPool) recordOwner(msgID, botID int64) {
	if msgID <= 0 || botID <= 0 {
		return
	}
	p.ownersMu.Lock()
	if len(p.msgOwners) >= maxTrackedMsgOwners {
		// Evict oldest ~20% by clearing small IDs to prevent unbounded memory growth.
		minKeep := msgID - int64(maxTrackedMsgOwners/2)
		for id := range p.msgOwners {
			if id < minKeep {
				delete(p.msgOwners, id)
			}
		}
	}
	p.msgOwners[msgID] = botID
	p.ownersMu.Unlock()
}

func (p *BotPool) lookupOwner(msgID int64) (int64, bool) {
	p.ownersMu.RLock()
	bid, ok := p.msgOwners[msgID]
	p.ownersMu.RUnlock()
	return bid, ok
}

func (p *BotPool) forgetOwner(msgID int64) {
	p.ownersMu.Lock()
	delete(p.msgOwners, msgID)
	p.ownersMu.Unlock()
}

func (p *BotPool) BotStats() []types.BotStats {
	now := time.Now()
	out := make([]types.BotStats, len(p.bots))
	for i, b := range p.bots {
		b.mu.Lock()
		out[i] = types.BotStats{
			BotID:         b.id,
			Username:      b.username,
			Healthy:       !b.revoked && now.After(b.quarantinedUntil),
			QuarantinedTo: b.quarantinedUntil,
			TotalRequests: b.totalRequests,
			RateLimitHits: b.rateLimitHits,
			Errors:        b.errors,
		}
		b.mu.Unlock()
	}
	return out
}

func (p *BotPool) on429() {
	p.govMu.Lock()
	defer p.govMu.Unlock()
	now := time.Now()
	cutoff := now.Add(-10 * time.Second)
	kept := p.recent429s[:0]
	for _, ts := range p.recent429s {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, now)
	p.recent429s = kept
	if len(kept) >= 2 {
		p.groupRate = max(0.15, p.groupRate*0.5)
		p.groupLimiter.SetLimit(rate.Limit(p.groupRate))
	}
}

// onWriteSuccess additively recovers groupLimiter strictly on actual group writes (never on reads!).
func (p *BotPool) onWriteSuccess() {
	p.govMu.Lock()
	defer p.govMu.Unlock()
	if p.groupRate < p.maxGroupRate {
		p.groupRate = min(p.maxGroupRate, p.groupRate+0.02)
		p.groupLimiter.SetLimit(rate.Limit(p.groupRate))
	}
}

func (p *BotPool) pickBot(ctx context.Context, exclude map[int64]bool) (*poolBot, error) {
	n := len(p.bots)
	for {
		now := time.Now()
		start := int(p.rr.Add(1)) % n
		var earliest time.Time
		allRevoked := true

		for i := 0; i < n; i++ {
			b := p.bots[(start+i)%n]
			if exclude != nil && exclude[b.id] {
				continue
			}
			b.mu.Lock()
			revoked := b.revoked
			qUntil := b.quarantinedUntil
			b.mu.Unlock()
			if revoked {
				continue
			}
			allRevoked = false
			if now.After(qUntil) {
				if err := p.waitLimiters(ctx, b); err != nil {
					return nil, err
				}
				return b, nil
			}
			if earliest.IsZero() || qUntil.Before(earliest) {
				earliest = qUntil
			}
		}

		if allRevoked {
			return nil, errors.New("telegram: no non-revoked bots remaining in pool")
		}
		if earliest.IsZero() {
			return nil, types.ErrRateLimited
		}
		wait := time.Until(earliest)
		if wait <= 0 {
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *BotPool) waitLimiters(ctx context.Context, b *poolBot) error {
	if err := p.groupLimiter.Wait(ctx); err != nil {
		return err
	}
	if err := b.chatLimiter.Wait(ctx); err != nil {
		return err
	}
	return b.globalLimiter.Wait(ctx)
}

func (p *BotPool) waitReadLimiter(ctx context.Context, b *poolBot) error {
	return b.globalLimiter.Wait(ctx)
}

func (p *BotPool) withFailover(ctx context.Context, fn func(b *poolBot) error) error {
	excluded := make(map[int64]bool)
	maxAttempts := max(3, len(p.bots)+1)
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		b, err := p.pickBot(ctx, excluded)
		if err != nil {
			if len(excluded) > 0 {
				excluded = make(map[int64]bool)
				continue
			}
			return err
		}
		err = fn(b)
		_, is429 := b.recordResult(err)
		if err == nil {
			p.onWriteSuccess()
			return nil
		}
		lastErr = err
		if is429 {
			p.on429()
			excluded[b.id] = true
			continue
		}
		var ae *APIError
		if errors.As(err, &ae) && ae.Code == 401 {
			excluded[b.id] = true
			continue
		}
		return err
	}
	return lastErr
}

// --- Topics ---

func (p *BotPool) CreateTopic(ctx context.Context, name string) (int64, error) {
	var topicID int64
	err := p.withFailover(ctx, func(b *poolBot) error {
		t, err := b.client.createForumTopic(ctx, p.chatID, name)
		if err != nil {
			return err
		}
		topicID = t.MessageThreadID
		return nil
	})
	return topicID, err
}

func (p *BotPool) DeleteTopic(ctx context.Context, topicID int64) error {
	return p.withFailover(ctx, func(b *poolBot) error {
		return b.client.deleteForumTopic(ctx, p.chatID, topicID)
	})
}

// --- Rows ---

func (p *BotPool) PutRow(ctx context.Context, topicID int64, payload []byte, caption string) (types.RowRef, error) {
	if len(payload) > p.maxBlobBytes {
		return types.RowRef{}, types.ErrPayloadTooLarge
	}
	text := string(payload)
	isDoc := transport.UTF16Len(text) > transport.MaxTextUTF16Units

	var ref types.RowRef
	err := p.withFailover(ctx, func(b *poolBot) error {
		var msg tgMessage
		var err error
		if isDoc {
			msg, err = b.client.sendDocument(ctx, p.chatID, topicID, "row.json", payload, caption)
		} else {
			msg, err = b.client.sendMessage(ctx, p.chatID, topicID, text)
		}
		if err != nil {
			return err
		}
		ref = types.RowRef{
			TopicID: topicID,
			MsgID:   msg.MessageID,
			BotID:   b.id,
			IsDoc:   isDoc,
		}
		if msg.Document != nil {
			ref.FileID = msg.Document.FileID
		}
		p.recordOwner(msg.MessageID, b.id)
		return nil
	})
	return ref, err
}

func (p *BotPool) UpdateRow(ctx context.Context, ref types.RowRef, payload []byte, caption string) (types.RowRef, bool, error) {
	if len(payload) > p.maxBlobBytes {
		return types.RowRef{}, false, types.ErrPayloadTooLarge
	}
	text := string(payload)
	wantDoc := transport.UTF16Len(text) > transport.MaxTextUTF16Units

	if owner, ok := p.botsByID[ref.BotID]; ok && owner.isAvailable(time.Now()) && ref.IsDoc == wantDoc {
		if err := p.waitLimiters(ctx, owner); err == nil {
			var msg tgMessage
			if wantDoc {
				msg, err = owner.client.editMessageMediaDoc(ctx, p.chatID, ref.MsgID, "row.json", payload, caption)
			} else {
				msg, err = owner.client.editMessageText(ctx, p.chatID, ref.MsgID, text)
			}
			if isNotModifiedErr(err) {
				owner.recordResult(nil)
				p.onWriteSuccess()
				return ref, false, nil
			}
			_, is429 := owner.recordResult(err)
			if err == nil {
				p.onWriteSuccess()
				nextRef := ref
				if msg.Document != nil && msg.Document.FileID != "" {
					nextRef.FileID = msg.Document.FileID
				}
				return nextRef, false, nil
			}
			if is429 {
				p.on429()
			}
			p.logger.Debug("in-place edit failed, falling back to CoW re-home",
				"msg_id", ref.MsgID, "owner_bot", ref.BotID, "err", err)
		}
	}

	newRef, err := p.PutRow(ctx, ref.TopicID, payload, caption)
	if err != nil {
		return types.RowRef{}, false, err
	}
	return newRef, true, nil
}

func (p *BotPool) DeleteRow(ctx context.Context, ref types.RowRef) error {
	if ref.BotID != 0 {
		if owner, ok := p.botsByID[ref.BotID]; ok && owner.isAvailable(time.Now()) {
			if err := p.waitLimiters(ctx, owner); err == nil {
				err = owner.client.deleteMessage(ctx, p.chatID, ref.MsgID)
				if err == nil || isMessageNotFoundErr(err) {
					owner.recordResult(nil)
					p.onWriteSuccess()
					p.forgetOwner(ref.MsgID)
					return nil
				}
				_, is429 := owner.recordResult(err)
				if is429 {
					p.on429()
				}
			}
		}
	}
	return p.DeleteMessages(ctx, []int64{ref.MsgID})
}

func (p *BotPool) DeleteMessages(ctx context.Context, msgIDs []int64) error {
	if len(msgIDs) == 0 {
		return nil
	}

	byOwner := make(map[int64][]int64)
	var unknown []int64
	for _, id := range msgIDs {
		if id <= 0 {
			continue
		}
		if bid, ok := p.lookupOwner(id); ok {
			byOwner[bid] = append(byOwner[bid], id)
		} else {
			unknown = append(unknown, id)
		}
	}

	deleteForBot := func(b *poolBot, ids []int64) error {
		for start := 0; start < len(ids); start += 100 {
			end := min(start+100, len(ids))
			chunk := ids[start:end]
			if err := p.waitLimiters(ctx, b); err != nil {
				return err
			}
			var err error
			if len(chunk) == 1 {
				err = b.client.deleteMessage(ctx, p.chatID, chunk[0])
			} else {
				err = b.client.deleteMessages(ctx, p.chatID, chunk)
			}
			if isMessageNotFoundErr(err) {
				err = nil
			}
			_, is429 := b.recordResult(err)
			if is429 {
				p.on429()
				return err
			}
			if err != nil {
				return err
			}
			p.onWriteSuccess()
		}
		return nil
	}

	for bid, ids := range byOwner {
		if b, ok := p.botsByID[bid]; ok && b.isAvailable(time.Now()) {
			if err := deleteForBot(b, ids); err == nil {
				for _, id := range ids {
					p.forgetOwner(id)
				}
			}
		} else {
			unknown = append(unknown, ids...)
		}
	}

	if len(unknown) > 0 {
		for _, b := range p.bots {
			if !b.isAvailable(time.Now()) {
				continue
			}
			_ = deleteForBot(b, unknown)
		}
	}
	return nil
}

func (p *BotPool) FetchPayload(ctx context.Context, ref types.RowRef) ([]byte, error) {
	if ref.IsDoc && ref.FileID != "" {
		rc, err := p.DownloadBlob(ctx, ref)
		if err != nil {
			return nil, err
		}
		defer rc.Close()
		return io.ReadAll(rc)
	}

	tryBot := func(b *poolBot) ([]byte, error) {
		if err := p.waitLimiters(ctx, b); err != nil {
			return nil, err
		}
		fwd, err := b.client.forwardMessage(ctx, p.chatID, p.chatID, ref.MsgID, ref.TopicID)
		if err != nil {
			if isMessageNotFoundErr(err) {
				return nil, types.ErrNotFound
			}
			_, is429 := b.recordResult(err)
			if is429 {
				p.on429()
			}
			return nil, err
		}
		b.recordResult(nil)
		p.onWriteSuccess()
		defer func() { _ = b.client.deleteMessage(context.Background(), p.chatID, fwd.MessageID) }()
		if fwd.Document != nil {
			f, err := b.client.getFile(ctx, fwd.Document.FileID)
			if err != nil {
				return nil, err
			}
			rc, err := b.client.downloadFile(ctx, f.FilePath)
			if err != nil {
				return nil, err
			}
			defer rc.Close()
			return io.ReadAll(rc)
		}
		return []byte(fwd.Text), nil
	}

	if ref.BotID != 0 {
		if owner, ok := p.botsByID[ref.BotID]; ok && owner.isAvailable(time.Now()) {
			if data, err := tryBot(owner); err == nil {
				return data, nil
			}
		}
	}

	var lastErr error = types.ErrNotFound
	for _, b := range p.bots {
		if b.id == ref.BotID || !b.isAvailable(time.Now()) {
			continue
		}
		data, err := tryBot(b)
		if err == nil {
			return data, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// --- Blobs ---

func (p *BotPool) UploadBlob(ctx context.Context, topicID int64, name string, r io.Reader, caption string) (types.RowRef, error) {
	limited := io.LimitReader(r, int64(p.maxBlobBytes)+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return types.RowRef{}, err
	}
	if len(data) > p.maxBlobBytes {
		return types.RowRef{}, types.ErrPayloadTooLarge
	}
	var ref types.RowRef
	err = p.withFailover(ctx, func(b *poolBot) error {
		msg, err := b.client.sendDocument(ctx, p.chatID, topicID, name, data, caption)
		if err != nil {
			return err
		}
		ref = types.RowRef{
			TopicID: topicID,
			MsgID:   msg.MessageID,
			BotID:   b.id,
			IsDoc:   true,
		}
		if msg.Document != nil {
			ref.FileID = msg.Document.FileID
		}
		p.recordOwner(msg.MessageID, b.id)
		return nil
	})
	return ref, err
}

func (p *BotPool) DownloadBlob(ctx context.Context, ref types.RowRef) (io.ReadCloser, error) {
	// Fast path: owner bot + known FileID (read-only limiter!).
	if ref.FileID != "" {
		if owner, ok := p.botsByID[ref.BotID]; ok && owner.isAvailable(time.Now()) {
			if err := p.waitReadLimiter(ctx, owner); err == nil {
				f, err := owner.client.getFile(ctx, ref.FileID)
				if err == nil && f.FilePath != "" {
					rc, err := owner.client.downloadFile(ctx, f.FilePath)
					owner.recordResult(err)
					if err == nil {
						return rc, nil
					}
				} else {
					owner.recordResult(err)
				}
			}
		}
	}

	// Fallback rescue via healthy bot.
	var body []byte
	err := p.withFailover(ctx, func(b *poolBot) error {
		fwd, err := b.client.forwardMessage(ctx, p.chatID, p.chatID, ref.MsgID, ref.TopicID)
		if err != nil {
			if isMessageNotFoundErr(err) {
				return types.ErrNotFound
			}
			return err
		}
		defer func() { _ = b.client.deleteMessage(context.Background(), p.chatID, fwd.MessageID) }()
		if fwd.Document == nil || fwd.Document.FileID == "" {
			return types.ErrNotFound
		}
		f, err := b.client.getFile(ctx, fwd.Document.FileID)
		if err != nil {
			return err
		}
		rc, err := b.client.downloadFile(ctx, f.FilePath)
		if err != nil {
			return err
		}
		defer rc.Close()
		body, err = io.ReadAll(rc)
		return err
	})
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

// --- Checkpointing & Crash Recovery ---

func (p *BotPool) PinManifest(ctx context.Context, sysTopicID int64, manifest []byte) (types.RowRef, error) {
	if len(manifest) > p.maxBlobBytes {
		return types.RowRef{}, types.ErrPayloadTooLarge
	}
	text := string(manifest)
	isDoc := transport.UTF16Len(text) > transport.MaxTextUTF16Units

	order := make([]*poolBot, 0, len(p.bots))
	for _, b := range p.bots {
		if b.isAvailable(time.Now()) {
			order = append(order, b)
		}
	}
	if len(order) == 0 {
		b, err := p.pickBot(ctx, nil)
		if err != nil {
			return types.RowRef{}, err
		}
		order = append(order, b)
	}

	var lastErr error
	for _, b := range order {
		if err := p.waitLimiters(ctx, b); err != nil {
			return types.RowRef{}, err
		}
		var msg tgMessage
		var err error
		if isDoc {
			msg, err = b.client.sendDocument(ctx, p.chatID, sysTopicID, "manifest.json", manifest, "tgdb_ckpt_v1")
		} else {
			msg, err = b.client.sendMessage(ctx, p.chatID, sysTopicID, text)
		}
		_, is429 := b.recordResult(err)
		if err != nil {
			if is429 {
				p.on429()
			}
			lastErr = err
			continue
		}
		p.onWriteSuccess()
		p.recordOwner(msg.MessageID, b.id)

		if err := p.waitLimiters(ctx, b); err != nil {
			return types.RowRef{}, err
		}
		err = b.client.pinChatMessage(ctx, p.chatID, msg.MessageID)
		_, is429 = b.recordResult(err)
		if err != nil {
			if is429 {
				p.on429()
			}
			lastErr = err
			continue
		}
		p.onWriteSuccess()

		ref := types.RowRef{
			TopicID: sysTopicID,
			MsgID:   msg.MessageID,
			BotID:   b.id,
			IsDoc:   isDoc,
		}
		if msg.Document != nil {
			ref.FileID = msg.Document.FileID
		}
		return ref, nil
	}
	return types.RowRef{}, lastErr
}

type manifestRank struct {
	isTGDB bool
	epoch  uint64
	seq    uint64
	msgID  int64
}

func rankManifest(data []byte, msgID int64) manifestRank {
	r := manifestRank{msgID: msgID}
	var hdr struct {
		Magic string `json:"_tgdb"`
		Epoch uint64 `json:"epoch"`
		Seq   uint64 `json:"seq"`
	}
	if err := json.Unmarshal(data, &hdr); err == nil && hdr.Magic == "tgdb_ckpt_v1" {
		r.isTGDB = true
		r.epoch = hdr.Epoch
		r.seq = hdr.Seq
	}
	return r
}

func isHigherRank(a, b manifestRank) bool {
	if b.msgID == 0 {
		return a.msgID > 0
	}
	// If either is a non-TGDB pin with a strictly newer MsgID (human pin clobber!), surface it
	// so the fail-closed pin-clobber guard catches it!
	if a.isTGDB && b.isTGDB {
		if a.epoch != b.epoch {
			return a.epoch > b.epoch
		}
		if a.seq != b.seq {
			return a.seq > b.seq
		}
	}
	return a.msgID > b.msgID
}

// LoadManifest queries getChat across ALL healthy bots in parallel and returns the
// manifest with highest (Epoch, Seq, MsgID) (surfacing newer non-TGDB pins for clobber protection).
func (p *BotPool) LoadManifest(ctx context.Context) ([]byte, types.RowRef, error) {
	type res struct {
		data []byte
		ref  types.RowRef
		bot  *poolBot
		err  error
	}
	chRes := make(chan res, len(p.bots))
	launched := 0

	for _, b := range p.bots {
		if !b.isAvailable(time.Now()) {
			continue
		}
		launched++
		go func(bot *poolBot) {
			if err := p.waitReadLimiter(ctx, bot); err != nil {
				chRes <- res{err: err}
				return
			}
			ch, err := bot.client.getChat(ctx, p.chatID)
			_, is429 := bot.recordResult(err)
			if err != nil {
				if is429 {
					p.on429()
				}
				chRes <- res{err: err}
				return
			}
			if ch.PinnedMessage == nil {
				chRes <- res{}
				return
			}
			pm := ch.PinnedMessage
			ref := types.RowRef{
				TopicID: pm.MessageThreadID,
				MsgID:   pm.MessageID,
				BotID:   bot.id,
			}
			if pm.From != nil && pm.From.ID != 0 {
				ref.BotID = pm.From.ID
			}
			var data []byte
			if pm.Document != nil {
				ref.IsDoc = true
				ref.FileID = pm.Document.FileID
				f, err := bot.client.getFile(ctx, pm.Document.FileID)
				if err != nil {
					chRes <- res{err: err}
					return
				}
				rc, err := bot.client.downloadFile(ctx, f.FilePath)
				if err != nil {
					chRes <- res{err: err}
					return
				}
				data, err = io.ReadAll(rc)
				rc.Close()
				if err != nil {
					chRes <- res{err: err}
					return
				}
			} else {
				data = []byte(pm.Text)
			}
			chRes <- res{data: data, ref: ref, bot: bot}
		}(b)
	}

	// Never treat "all bots temporarily unavailable/revoked" as ErrNotFound (which would
	// trigger a fresh bootstrap!). Wait for a bot or fail closed with an error.
	if launched == 0 {
		b, err := p.pickBot(ctx, nil)
		if err != nil {
			return nil, types.RowRef{}, err
		}
		ch, err := b.client.getChat(ctx, p.chatID)
		_, is429 := b.recordResult(err)
		if err != nil {
			if is429 {
				p.on429()
			}
			return nil, types.RowRef{}, err
		}
		if ch.PinnedMessage == nil {
			return nil, types.RowRef{}, types.ErrNotFound
		}
		pm := ch.PinnedMessage
		ref := types.RowRef{TopicID: pm.MessageThreadID, MsgID: pm.MessageID, BotID: b.id}
		if pm.From != nil && pm.From.ID != 0 {
			ref.BotID = pm.From.ID
		}
		var data []byte
		if pm.Document != nil {
			ref.IsDoc = true
			ref.FileID = pm.Document.FileID
			f, err := b.client.getFile(ctx, pm.Document.FileID)
			if err != nil {
				return nil, types.RowRef{}, err
			}
			rc, err := b.client.downloadFile(ctx, f.FilePath)
			if err != nil {
				return nil, types.RowRef{}, err
			}
			data, err = io.ReadAll(rc)
			rc.Close()
			if err != nil {
				return nil, types.RowRef{}, err
			}
		} else {
			data = []byte(pm.Text)
		}
		p.recordOwner(ref.MsgID, b.id)
		return data, ref, nil
	}

	var bestData []byte
	var bestRef types.RowRef
	var bestRank manifestRank
	var bestBot *poolBot
	var lastErr error

	for i := 0; i < launched; i++ {
		r := <-chRes
		if r.err != nil {
			lastErr = r.err
			continue
		}
		if r.ref.MsgID == 0 {
			continue
		}
		rk := rankManifest(r.data, r.ref.MsgID)
		if isHigherRank(rk, bestRank) {
			bestRank = rk
			bestRef = r.ref
			bestData = r.data
			bestBot = r.bot
		}
	}

	if bestRef.MsgID > 0 {
		if bestBot != nil {
			p.recordOwner(bestRef.MsgID, bestBot.id)
		}
		return bestData, bestRef, nil
	}
	if lastErr != nil {
		return nil, types.RowRef{}, lastErr
	}
	return nil, types.RowRef{}, types.ErrNotFound
}

// ScanGap discovers head_msg_id via a single probe message and scans (fromMsgID+1..head)
// across all pool bots with retry-on-429 and loud error propagation (never silently drops gap messages!).
func (p *BotPool) ScanGap(ctx context.Context, sysTopicID int64, fromMsgID int64) ([]transport.RawMessage, int64, error) {
	var probeID int64
	var probeBot *poolBot
	err := p.withFailover(ctx, func(b *poolBot) error {
		msg, err := b.client.sendMessage(ctx, p.chatID, sysTopicID, `{"_tgdb":"probe"}`)
		if err != nil {
			return err
		}
		probeID = msg.MessageID
		probeBot = b
		p.recordOwner(probeID, b.id)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		if probeBot != nil {
			_ = probeBot.client.deleteMessage(context.Background(), p.chatID, probeID)
			p.forgetOwner(probeID)
		}
	}()

	head := probeID - 1
	if fromMsgID <= 0 || head <= fromMsgID {
		return nil, head, nil
	}

	var mu sync.Mutex
	var rawMsgs []transport.RawMessage
	var scanErr error
	toDeleteByBot := make(map[int64][]int64)

	sem := make(chan struct{}, min(len(p.bots), 4))
	var wg sync.WaitGroup

	for id := fromMsgID + 1; id <= head; id++ {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil, head, ctx.Err()
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(targetID int64) {
			defer wg.Done()
			defer func() { <-sem }()

			var firstErr error
			for _, b := range p.bots {
				var botErr error
				for attempt := 0; attempt < 5; attempt++ {
					if !b.isAvailable(time.Now()) {
						b.mu.Lock()
						revoked := b.revoked
						wait := time.Until(b.quarantinedUntil)
						b.mu.Unlock()
						if revoked {
							break
						}
						if wait > 0 && wait <= 15*time.Second {
							t := time.NewTimer(wait)
							select {
							case <-ctx.Done():
								t.Stop()
								return
							case <-t.C:
							}
						} else if wait > 15*time.Second {
							botErr = types.ErrRateLimited
							break
						}
					}

					if err := p.waitReadLimiter(ctx, b); err != nil {
						return
					}
					fwd, err := b.client.forwardMessage(ctx, p.chatID, p.chatID, targetID, sysTopicID)
					if err != nil {
						if isUnforwardableServiceMsgErr(err) {
							return // service messages can't be forwarded by ANY bot
						}
						if isMessageNotFoundErr(err) {
							botErr = nil // THIS bot definitely does not own targetID; do NOT clear another bot's error!
							break
						}
						retryAfter, is429 := b.recordResult(err)
						if is429 {
							p.on429()
							botErr = err
							t := time.NewTimer(retryAfter)
							select {
							case <-ctx.Done():
								t.Stop()
								return
							case <-t.C:
							}
							continue
						}
						botErr = err
						break
					}

					b.recordResult(nil)
					p.onWriteSuccess()
					p.recordOwner(targetID, b.id)
					p.recordOwner(fwd.MessageID, b.id)

					rm := transport.RawMessage{
						MsgID:   targetID,
						BotID:   b.id,
						Text:    fwd.Text,
						Caption: fwd.Caption,
						IsDoc:   fwd.Document != nil,
					}
					if fwd.Document != nil {
						rm.FileID = fwd.Document.FileID
					}
					mu.Lock()
					rawMsgs = append(rawMsgs, rm)
					toDeleteByBot[b.id] = append(toDeleteByBot[b.id], fwd.MessageID)
					mu.Unlock()
					return
				}
				if botErr != nil && firstErr == nil {
					firstErr = botErr
				}
			}
			if firstErr != nil {
				mu.Lock()
				if scanErr == nil {
					scanErr = fmt.Errorf("scan gap msg %d failed: %w", targetID, firstErr)
				}
				mu.Unlock()
			}
		}(id)
	}
	wg.Wait()

	for bid, ids := range toDeleteByBot {
		if b, ok := p.botsByID[bid]; ok && len(ids) > 0 {
			for start := 0; start < len(ids); start += 100 {
				end := min(start+100, len(ids))
				chunk := ids[start:end]
				if len(chunk) == 1 {
					_ = b.client.deleteMessage(ctx, p.chatID, chunk[0])
				} else {
					_ = b.client.deleteMessages(ctx, p.chatID, chunk)
				}
			}
		}
	}
	if ctx.Err() != nil {
		return nil, head, ctx.Err()
	}
	if scanErr != nil {
		return nil, head, scanErr
	}
	sort.Slice(rawMsgs, func(i, j int) bool { return rawMsgs[i].MsgID < rawMsgs[j].MsgID })
	return rawMsgs, head, nil
}

// WatchExternal runs getUpdates on a healthy leader bot (failing over if revoked),
// filters strictly to p.chatID, and forwards both Text and Caption of pinned_message events.
func (p *BotPool) WatchExternal(ctx context.Context) (<-chan transport.ExternalEvent, error) {
	out := make(chan transport.ExternalEvent, 32)
	go func() {
		defer close(out)
		leaderIdx := 0
		var offset int64
		flushed := false

		rotateLeader := func() bool {
			n := len(p.bots)
			now := time.Now()
			for i := 1; i <= n; i++ {
				cand := (leaderIdx + i) % n
				if p.bots[cand].isAvailable(now) {
					leaderIdx = cand
					offset = 0 // Telegram update_ids are per-bot independent!
					flushed = false
					return true
				}
			}
			leaderIdx = (leaderIdx + 1) % n
			offset = 0
			flushed = false
			return false
		}

		for {
			if ctx.Err() != nil {
				return
			}
			leader := p.bots[leaderIdx%len(p.bots)]
			if !leader.isAvailable(time.Now()) {
				if rotateLeader() {
					continue
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(1 * time.Second):
					continue
				}
			}

			if !flushed {
				stale, err := leader.client.getUpdates(ctx, -1, 0)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					var ae *APIError
					if errors.As(err, &ae) && ae.Code == 401 {
						leader.recordResult(err)
						if rotateLeader() {
							continue
						}
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(1 * time.Second):
						continue
					}
				}
				for _, u := range stale {
					if u.UpdateID >= offset {
						offset = u.UpdateID + 1
					}
				}
				flushed = true
			}

			updates, err := leader.client.getUpdates(ctx, offset, 20)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				var ae *APIError
				if errors.As(err, &ae) && ae.Code == 401 {
					leader.recordResult(err)
					if rotateLeader() {
						continue
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
					continue
				}
			}
			for _, u := range updates {
				if u.UpdateID >= offset {
					offset = u.UpdateID + 1
				}
				if u.Message == nil || u.Message.PinnedMessage == nil {
					continue
				}
				// Strictly ignore events from unrelated chats!
				if u.Message.Chat != nil && u.Message.Chat.ID != 0 && u.Message.Chat.ID != p.chatID {
					continue
				}
				pm := u.Message.PinnedMessage
				chatID := p.chatID
				if u.Message.Chat != nil && u.Message.Chat.ID != 0 {
					chatID = u.Message.Chat.ID
				}
				select {
				case out <- transport.ExternalEvent{
					Type:    transport.EventPinChanged,
					ChatID:  chatID,
					MsgID:   pm.MessageID,
					TopicID: pm.MessageThreadID,
					Text:    pm.Text,
					Caption: pm.Caption,
				}:
				default:
				}
			}
		}
	}()
	return out, nil
}

var _ transport.Transport = (*BotPool)(nil)
