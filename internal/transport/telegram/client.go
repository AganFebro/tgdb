package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

const defaultBaseURL = "https://api.telegram.org"

var botTokenURLRe = regexp.MustCompile(`/bot[^/\s"']+`)

type scrubbedError struct {
	msg    string
	ctxErr error
}

func (e *scrubbedError) Error() string { return e.msg }
func (e *scrubbedError) Unwrap() error { return e.ctxErr }

// scrubTokenErr redacts raw Telegram bot tokens from transport/URL errors so they
// can never leak into HTTP responses or logs, while preserving context cancellation checks.
func scrubTokenErr(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if !strings.Contains(msg, "/bot") {
		return err
	}
	var ctxErr error
	switch {
	case errors.Is(err, context.Canceled):
		ctxErr = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		ctxErr = context.DeadlineExceeded
	}
	return &scrubbedError{
		msg:    botTokenURLRe.ReplaceAllString(msg, "/bot[REDACTED]"),
		ctxErr: ctxErr,
	}
}

// APIError represents an error returned by the Telegram Bot API.
type APIError struct {
	Code        int
	Description string
	RetryAfter  int
}

func (e *APIError) Error() string {
	if e.RetryAfter > 0 {
		return fmt.Sprintf("telegram api %d: %s (retry_after=%ds)", e.Code, e.Description, e.RetryAfter)
	}
	return fmt.Sprintf("telegram api %d: %s", e.Code, e.Description)
}

func isNotModifiedErr(err error) bool {
	var ae *APIError
	if errors.As(err, &ae) {
		return strings.Contains(strings.ToLower(ae.Description), "message is not modified")
	}
	return false
}

func isMessageNotFoundErr(err error) bool {
	var ae *APIError
	if errors.As(err, &ae) {
		d := strings.ToLower(ae.Description)
		return strings.Contains(d, "message to forward not found") ||
			strings.Contains(d, "message to edit not found") ||
			strings.Contains(d, "message to delete not found") ||
			strings.Contains(d, "message not found") ||
			strings.Contains(d, "message_id_invalid")
	}
	return false
}

func isUnforwardableServiceMsgErr(err error) bool {
	var ae *APIError
	if errors.As(err, &ae) {
		return strings.Contains(strings.ToLower(ae.Description), "can't be forwarded")
	}
	return false
}

type tgEnvelope struct {
	OK          bool            `json:"ok"`
	Result      json.RawMessage `json:"result"`
	ErrorCode   int             `json:"error_code"`
	Description string          `json:"description"`
	Parameters  *struct {
		RetryAfter int `json:"retry_after"`
	} `json:"parameters"`
}

type tgUser struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
}

type tgDocument struct {
	FileID   string `json:"file_id"`
	FileName string `json:"file_name"`
	FileSize int64  `json:"file_size"`
}

type tgChatRef struct {
	ID int64 `json:"id"`
}

type tgMessage struct {
	MessageID       int64       `json:"message_id"`
	MessageThreadID int64       `json:"message_thread_id"`
	Chat            *tgChatRef  `json:"chat"`
	From            *tgUser     `json:"from"`
	Text            string      `json:"text"`
	Caption         string      `json:"caption"`
	Document        *tgDocument `json:"document"`
	PinnedMessage   *tgMessage  `json:"pinned_message"`
}

type tgChat struct {
	ID            int64      `json:"id"`
	PinnedMessage *tgMessage `json:"pinned_message"`
}

type tgForumTopic struct {
	MessageThreadID int64  `json:"message_thread_id"`
	Name            string `json:"name"`
}

type tgFile struct {
	FileID   string `json:"file_id"`
	FilePath string `json:"file_path"`
	FileSize int64  `json:"file_size"`
}

type tgUpdate struct {
	UpdateID      int64      `json:"update_id"`
	Message       *tgMessage `json:"message"`
	EditedMessage *tgMessage `json:"edited_message"`
}

type botClient struct {
	token      string
	baseURL    string
	http       *http.Client // short-timeout API client
	streamHTTP *http.Client // no total-body timeout (for getUpdates & 15MB downloads)
}

func newBotClient(token, baseURL string, apiHC, streamHC *http.Client) *botClient {
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if apiHC == nil {
		apiHC = &http.Client{}
	}
	if streamHC == nil {
		streamHC = apiHC
	}
	return &botClient{token: token, baseURL: baseURL, http: apiHC, streamHTTP: streamHC}
}

func (c *botClient) callJSON(ctx context.Context, hc *http.Client, method string, params any, out any) error {
	var body io.Reader
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	url := fmt.Sprintf("%s/bot%s/%s", c.baseURL, c.token, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	if err != nil {
		return scrubTokenErr(err)
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(hc, req, out)
}

// callMultipart streams multipart uploads through io.Pipe so 15 MB uploads do not
// allocate an extra 15 MB copy inside a bytes.Buffer.
func (c *botClient) callMultipart(ctx context.Context, method string, fields map[string]string, fileField, fileName string, fileData []byte, out any) error {
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	contentType := mw.FormDataContentType()

	go func() {
		var wErr error
		for k, v := range fields {
			if wErr = mw.WriteField(k, v); wErr != nil {
				break
			}
		}
		if wErr == nil && fileField != "" {
			var fw io.Writer
			fw, wErr = mw.CreateFormFile(fileField, fileName)
			if wErr == nil {
				_, wErr = fw.Write(fileData)
			}
		}
		if closeErr := mw.Close(); wErr == nil {
			wErr = closeErr
		}
		_ = pw.CloseWithError(wErr)
	}()

	url := fmt.Sprintf("%s/bot%s/%s", c.baseURL, c.token, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, pr)
	if err != nil {
		_ = pr.Close()
		return scrubTokenErr(err)
	}
	req.Header.Set("Content-Type", contentType)
	err = c.do(c.streamHTTP, req, out)
	_ = pr.Close()
	return err
}

func (c *botClient) do(hc *http.Client, req *http.Request, out any) error {
	resp, err := hc.Do(req)
	if err != nil {
		return scrubTokenErr(err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return scrubTokenErr(err)
	}
	var env tgEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("telegram decode (%d): %w", resp.StatusCode, err)
	}
	if !env.OK {
		ae := &APIError{
			Code:        env.ErrorCode,
			Description: env.Description,
		}
		if ae.Code == 0 {
			ae.Code = resp.StatusCode
		}
		if env.Parameters != nil {
			ae.RetryAfter = env.Parameters.RetryAfter
		}
		return ae
	}
	if out != nil && len(env.Result) > 0 {
		if err := json.Unmarshal(env.Result, out); err != nil {
			return fmt.Errorf("telegram unmarshal result: %w", err)
		}
	}
	return nil
}

func (c *botClient) getMe(ctx context.Context) (tgUser, error) {
	var u tgUser
	err := c.callJSON(ctx, c.http, "getMe", nil, &u)
	return u, err
}

func (c *botClient) createForumTopic(ctx context.Context, chatID int64, name string) (tgForumTopic, error) {
	var topic tgForumTopic
	err := c.callJSON(ctx, c.http, "createForumTopic", map[string]any{
		"chat_id": chatID,
		"name":    name,
	}, &topic)
	return topic, err
}

func (c *botClient) deleteForumTopic(ctx context.Context, chatID, topicID int64) error {
	return c.callJSON(ctx, c.http, "deleteForumTopic", map[string]any{
		"chat_id":           chatID,
		"message_thread_id": topicID,
	}, nil)
}

func (c *botClient) sendMessage(ctx context.Context, chatID, topicID int64, text string) (tgMessage, error) {
	p := map[string]any{
		"chat_id":              chatID,
		"text":                 text,
		"disable_notification": true,
	}
	if topicID > 0 {
		p["message_thread_id"] = topicID
	}
	var msg tgMessage
	err := c.callJSON(ctx, c.http, "sendMessage", p, &msg)
	return msg, err
}

func (c *botClient) sendDocument(ctx context.Context, chatID, topicID int64, fileName string, data []byte, caption string) (tgMessage, error) {
	fields := map[string]string{
		"chat_id":              strconv.FormatInt(chatID, 10),
		"disable_notification": "true",
	}
	if topicID > 0 {
		fields["message_thread_id"] = strconv.FormatInt(topicID, 10)
	}
	if caption != "" {
		fields["caption"] = caption
	}
	var msg tgMessage
	err := c.callMultipart(ctx, "sendDocument", fields, "document", fileName, data, &msg)
	return msg, err
}

func (c *botClient) editMessageText(ctx context.Context, chatID, msgID int64, text string) (tgMessage, error) {
	var msg tgMessage
	err := c.callJSON(ctx, c.http, "editMessageText", map[string]any{
		"chat_id":    chatID,
		"message_id": msgID,
		"text":       text,
	}, &msg)
	return msg, err
}

func (c *botClient) editMessageMediaDoc(ctx context.Context, chatID, msgID int64, fileName string, data []byte, caption string) (tgMessage, error) {
	mediaObj := map[string]any{
		"type":  "document",
		"media": "attach://document",
	}
	if caption != "" {
		mediaObj["caption"] = caption
	}
	mediaJSON, _ := json.Marshal(mediaObj)
	fields := map[string]string{
		"chat_id":    strconv.FormatInt(chatID, 10),
		"message_id": strconv.FormatInt(msgID, 10),
		"media":      string(mediaJSON),
	}
	var msg tgMessage
	err := c.callMultipart(ctx, "editMessageMedia", fields, "document", fileName, data, &msg)
	return msg, err
}

func (c *botClient) deleteMessage(ctx context.Context, chatID, msgID int64) error {
	return c.callJSON(ctx, c.http, "deleteMessage", map[string]any{
		"chat_id":    chatID,
		"message_id": msgID,
	}, nil)
}

func (c *botClient) deleteMessages(ctx context.Context, chatID int64, msgIDs []int64) error {
	return c.callJSON(ctx, c.http, "deleteMessages", map[string]any{
		"chat_id":     chatID,
		"message_ids": msgIDs,
	}, nil)
}

func (c *botClient) forwardMessage(ctx context.Context, chatID, fromChatID, msgID, topicID int64) (tgMessage, error) {
	p := map[string]any{
		"chat_id":              chatID,
		"from_chat_id":         fromChatID,
		"message_id":           msgID,
		"disable_notification": true,
	}
	if topicID > 0 {
		p["message_thread_id"] = topicID
	}
	var msg tgMessage
	err := c.callJSON(ctx, c.http, "forwardMessage", p, &msg)
	return msg, err
}

func (c *botClient) pinChatMessage(ctx context.Context, chatID, msgID int64) error {
	return c.callJSON(ctx, c.http, "pinChatMessage", map[string]any{
		"chat_id":              chatID,
		"message_id":           msgID,
		"disable_notification": true,
	}, nil)
}

func (c *botClient) getChat(ctx context.Context, chatID int64) (tgChat, error) {
	var ch tgChat
	err := c.callJSON(ctx, c.http, "getChat", map[string]any{"chat_id": chatID}, &ch)
	return ch, err
}

func (c *botClient) getFile(ctx context.Context, fileID string) (tgFile, error) {
	var f tgFile
	err := c.callJSON(ctx, c.http, "getFile", map[string]any{"file_id": fileID}, &f)
	return f, err
}

func (c *botClient) downloadFile(ctx context.Context, filePath string) (io.ReadCloser, error) {
	url := fmt.Sprintf("%s/file/bot%s/%s", c.baseURL, c.token, strings.TrimLeft(filePath, "/"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, scrubTokenErr(err)
	}
	resp, err := c.streamHTTP.Do(req)
	if err != nil {
		return nil, scrubTokenErr(err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("telegram file download failed: status %d", resp.StatusCode)
	}
	return resp.Body, nil
}

func (c *botClient) getUpdates(ctx context.Context, offset int64, timeoutSec int) ([]tgUpdate, error) {
	var updates []tgUpdate
	err := c.callJSON(ctx, c.streamHTTP, "getUpdates", map[string]any{
		"offset":          offset,
		"timeout":         timeoutSec,
		"allowed_updates": []string{"message", "edited_message"},
	}, &updates)
	return updates, err
}
