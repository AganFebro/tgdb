package transport

import (
	"context"
	"io"
	"unicode/utf16"

	"tgdb/internal/types"
)

// MaxTextUTF16Units is Telegram's text message length limit (4096 UTF-16 code units).
const MaxTextUTF16Units = 4096

// SafeBotAPIMaxBlobBytes stays safely under Bot API's 20 MB getFile download ceiling.
const SafeBotAPIMaxBlobBytes = 15 * 1024 * 1024

// UTF16Len returns the UTF-16 code unit length of a string (as Telegram counts characters).
func UTF16Len(s string) int {
	n := 0
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}

// RawMessage represents a message scanned during crash-gap recovery.
type RawMessage struct {
	MsgID   int64
	BotID   int64
	TopicID int64
	Text    string
	Caption string
	FileID  string
	IsDoc   bool
}

// ExternalEventType classifies live Telegram updates observed by the leader bot.
type ExternalEventType string

const (
	EventPinChanged ExternalEventType = "pin_changed"
	EventMessage    ExternalEventType = "message"
)

// ExternalEvent is emitted by WatchExternal on the designated leader bot.
type ExternalEvent struct {
	Type    ExternalEventType
	ChatID  int64
	MsgID   int64
	TopicID int64
	Text    string
	Caption string
}

// Transport is the storage abstraction hiding Telegram Bot API (or future MTProto)
// details from the database engine.
type Transport interface {
	Name() string
	MaxBlobBytes() int
	BotStats() []types.BotStats

	// Topics (Tables)
	CreateTopic(ctx context.Context, name string) (topicID int64, err error)
	DeleteTopic(ctx context.Context, topicID int64) error

	// Row Operations
	PutRow(ctx context.Context, topicID int64, payload []byte, caption string) (types.RowRef, error)
	UpdateRow(ctx context.Context, ref types.RowRef, payload []byte, caption string) (newRef types.RowRef, rehomed bool, err error)
	DeleteRow(ctx context.Context, ref types.RowRef) error
	DeleteMessages(ctx context.Context, msgIDs []int64) error
	FetchPayload(ctx context.Context, ref types.RowRef) ([]byte, error)

	// Blobs (Checkpoints & #_storage)
	UploadBlob(ctx context.Context, topicID int64, name string, r io.Reader, caption string) (types.RowRef, error)
	DownloadBlob(ctx context.Context, ref types.RowRef) (io.ReadCloser, error)

	// Checkpointing & Crash Recovery
	PinManifest(ctx context.Context, sysTopicID int64, manifest []byte) (types.RowRef, error)
	LoadManifest(ctx context.Context) (manifest []byte, ref types.RowRef, err error)
	ScanGap(ctx context.Context, sysTopicID int64, fromMsgID int64) (msgs []RawMessage, headMsgID int64, err error)

	// Leader Watch
	WatchExternal(ctx context.Context) (<-chan ExternalEvent, error)
}
