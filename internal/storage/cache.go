package storage

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const singleflightLoadTimeout = 2 * time.Minute

type blobCacheKey struct {
	sha256 string
	keyID  string
}

type blobCacheEntry struct {
	key  blobCacheKey
	data []byte
	elem *list.Element
}

type inflightCall struct {
	done chan struct{}
	data []byte
	err  error
}

// blobCache is a pure-stdlib RAM-only LRU cache with built-in singleflight
// deduplication and single-item admission cap. Keys are immutable (sha256, key_id)
// pairs so overwrites or ACL changes can never serve stale data.
type blobCache struct {
	maxBytes     int64
	maxItemBytes int

	mu       sync.Mutex
	ll       *list.List
	entries  map[blobCacheKey]*blobCacheEntry
	curBytes int64
	inFlight map[blobCacheKey]*inflightCall

	hits   atomic.Uint64
	misses atomic.Uint64
}

func newBlobCache(maxBytes int64, maxItemBytes int) *blobCache {
	if maxBytes <= 0 {
		return nil
	}
	if maxItemBytes <= 0 {
		maxItemBytes = defaultMaxCacheItemBytes
	}
	return &blobCache{
		maxBytes:     maxBytes,
		maxItemBytes: maxItemBytes,
		ll:           list.New(),
		entries:      make(map[blobCacheKey]*blobCacheEntry),
		inFlight:     make(map[blobCacheKey]*inflightCall),
	}
}

func (c *blobCache) recordMiss() {
	if c != nil {
		c.misses.Add(1)
	}
}

func (c *blobCache) getOrLoad(ctx context.Context, key blobCacheKey, loader func(context.Context) ([]byte, error)) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if ent, ok := c.entries[key]; ok {
		c.ll.MoveToFront(ent.elem)
		data := ent.data
		c.mu.Unlock()
		c.hits.Add(1)
		return data, nil
	}

	if call, ok := c.inFlight[key]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			if call.err != nil {
				return nil, call.err
			}
			c.hits.Add(1)
			return call.data, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	call := &inflightCall{done: make(chan struct{})}
	c.inFlight[key] = call
	c.mu.Unlock()

	c.misses.Add(1)

	go func() {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), singleflightLoadTimeout)
		defer cancel()

		var (
			data []byte
			err  error
		)
		defer func() {
			c.mu.Lock()
			delete(c.inFlight, key)
			if err == nil {
				c.putLocked(key, data)
			}
			c.mu.Unlock()
			call.data = data
			call.err = err
			close(call.done)
		}()

		data, err = loader(loadCtx)
	}()

	select {
	case <-call.done:
		return call.data, call.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *blobCache) putLocked(key blobCacheKey, data []byte) {
	if c.maxBytes <= 0 || len(data) > c.maxItemBytes || int64(len(data)) > c.maxBytes {
		return
	}
	if existing, ok := c.entries[key]; ok {
		c.curBytes += int64(len(data)) - int64(len(existing.data))
		existing.data = data
		c.ll.MoveToFront(existing.elem)
	} else {
		ent := &blobCacheEntry{
			key:  key,
			data: data,
		}
		ent.elem = c.ll.PushFront(ent)
		c.entries[key] = ent
		c.curBytes += int64(len(data))
	}

	for c.curBytes > c.maxBytes {
		back := c.ll.Back()
		if back == nil {
			break
		}
		evict := back.Value.(*blobCacheEntry)
		c.ll.Remove(back)
		delete(c.entries, evict.key)
		c.curBytes -= int64(len(evict.data))
	}
}

func (c *blobCache) stats() (hits, misses uint64, bytesUsed int64, entries int) {
	if c == nil {
		return 0, 0, 0, 0
	}
	c.mu.Lock()
	bytesUsed = c.curBytes
	entries = len(c.entries)
	c.mu.Unlock()
	return c.hits.Load(), c.misses.Load(), bytesUsed, entries
}
