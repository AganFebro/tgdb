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
	"strconv"
	"strings"
)

const defaultBaseURL = "https://api.telegram.org"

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

type tgMessage struct {
	MessageID       int64       `json:"message_id"`
	MessageThreadID int64       `json:"message_thread_id"`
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
	token   string
	baseURL string
	http    *http.Client
}

func newBotClient(token, baseURL string, hc *http.Client) *botClient {
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if hc == nil {
		hc = &http.Client{}
	}
	return &botClient{token: token, baseURL: baseURL, http: hc}
}

func (c *botClient) callJSON(ctx context.Context, method string, params any, out any) error {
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
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, out)
}

func (c *botClient) callMultipart(ctx context.Context, method string, fields map[string]string, fileField, fileName string, fileData []byte, out any) error {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			return err
		}
	}
	if fileField != "" {
		fw, err := mw.CreateFormFile(fileField, fileName)
		if err != nil {
			return err
		}
		if _, err := fw.Write(fileData); err != nil {
			return err
		}
	}
	if err := mw.Close(); err != nil {
		return err
	}

	url := fmt.Sprintf("%s/bot%s/%s", c.baseURL, c.token, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &buf)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return c.do(req, out)
}

func (c *botClient) do(req *http.Request, out any) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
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
	err := c.callJSON(ctx, "getMe", nil, &u)
	return u, err
}

func (c *botClient) createForumTopic(ctx context.Context, chatID int64, name string) (tgForumTopic, error) {
	var topic tgForumTopic
	err := c.callJSON(ctx, "createForumTopic", map[string]any{
		"chat_id": chatID,
		"name":    name,
	}, &topic)
	return topic, err
}

func (c *botClient) deleteForumTopic(ctx context.Context, chatID, topicID int64) error {
	return c.callJSON(ctx, "deleteForumTopic", map[string]any{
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
	err := c.callJSON(ctx, "sendMessage", p, &msg)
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
	err := c.callJSON(ctx, "editMessageText", map[string]any{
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
	return c.callJSON(ctx, "deleteMessage", map[string]any{
		"chat_id":    chatID,
		"message_id": msgID,
	}, nil)
}

func (c *botClient) deleteMessages(ctx context.Context, chatID int64, msgIDs []int64) error {
	return c.callJSON(ctx, "deleteMessages", map[string]any{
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
	err := c.callJSON(ctx, "forwardMessage", p, &msg)
	return msg, err
}

func (c *botClient) pinChatMessage(ctx context.Context, chatID, msgID int64) error {
	return c.callJSON(ctx, "pinChatMessage", map[string]any{
		"chat_id":              chatID,
		"message_id":           msgID,
		"disable_notification": true,
	}, nil)
}

func (c *botClient) getChat(ctx context.Context, chatID int64) (tgChat, error) {
	var ch tgChat
	err := c.callJSON(ctx, "getChat", map[string]any{"chat_id": chatID}, &ch)
	return ch, err
}

func (c *botClient) getFile(ctx context.Context, fileID string) (tgFile, error) {
	var f tgFile
	err := c.callJSON(ctx, "getFile", map[string]any{"file_id": fileID}, &f)
	return f, err
}

func (c *botClient) downloadFile(ctx context.Context, filePath string) (io.ReadCloser, error) {
	url := fmt.Sprintf("%s/file/bot%s/%s", c.baseURL, c.token, strings.TrimLeft(filePath, "/"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("telegram file download failed: status %d", resp.StatusCode)
	}
	return resp.Body, nil
}

func (c *botClient) getUpdates(ctx context.Context, offset int64, timeoutSec int) ([]tgUpdate, error) {
	var updates []tgUpdate
	err := c.callJSON(ctx, "getUpdates", map[string]any{
		"offset":          offset,
		"timeout":         timeoutSec,
		"allowed_updates": []string{"message", "edited_message"},
	}, &updates)
	return updates, err
}
