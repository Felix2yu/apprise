// Package hub is the client side of the chuanyan hub: publish events and
// state, read current state, and subscribe to a topic with replay.
//
// This is deliberately separate from the Apprise URL targets: applications
// exchanging messages and state should link this package instead of shelling
// out to a CLI.
package hub

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrNotFound 表示状态槽位或消息不存在。
var ErrNotFound = errors.New("hub: not found")

// APIError 是服务端返回的非 2xx 响应。
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string {
	if e.Message == "" {
		return "hub: unexpected status " + http.StatusText(e.Status)
	}
	return fmt.Sprintf("hub: %s (%d)", e.Message, e.Status)
}

// Message 是中枢消息的线协议形状。
type Message struct {
	ID    string `json:"id"`
	Topic string `json:"topic"`
	Kind  string `json:"kind"`
	// Event 区分普通消息与状态控制事件。空或 "message" 是普通消息；其余
	// （message_clear 已读、message_unread 取消已读、message_update 钉住/归档、
	// message_delete 删除）是服务端广播的状态变更，只出现在订阅流里。
	Event         string   `json:"event,omitempty"`
	State         string   `json:"state,omitempty"`
	SequenceID    string   `json:"sequence_id,omitempty"`
	Title         string   `json:"title,omitempty"`
	Message       string   `json:"message,omitempty"`
	ContentType   string   `json:"content_type,omitempty"`
	CorrelationID string   `json:"correlation_id,omitempty"`
	Priority      int      `json:"priority,omitempty"`
	Tags          []string `json:"tags,omitempty"`
	Click         string   `json:"click,omitempty"`
	Time          int64    `json:"time"`
	Cursor        int64    `json:"cursor,omitempty"`
}

// IsControl 判断是否为状态控制事件（而非一条新消息）。
func (m Message) IsControl() bool {
	return m.Event != "" && m.Event != "message"
}

// PublishInput 描述一次发布。Payload 与 Message 互斥。
type PublishInput struct {
	Kind           string   `json:"kind,omitempty"`
	Key            string   `json:"key,omitempty"`
	Title          string   `json:"title,omitempty"`
	Message        string   `json:"message,omitempty"`
	Payload        any      `json:"payload,omitempty"`
	CorrelationID  string   `json:"correlation_id,omitempty"`
	IdempotencyKey string   `json:"idempotency_key,omitempty"`
	Priority       int      `json:"priority,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	Click          string   `json:"click,omitempty"`
}

// Client 访问一个传言实例的中枢面。
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

// New 创建客户端；baseURL 形如 https://notify.example.com。
func New(baseURL, token string) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("hub: base URL must be absolute http(s)")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("hub: token is required")
	}
	return &Client{
		BaseURL: strings.TrimRight(parsed.String(), "/"),
		Token:   strings.TrimSpace(token),
		HTTP:    &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

func (c *Client) do(ctx context.Context, method, path string, body any, idempotencyKey string) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("hub: encode body: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.Token)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if idempotencyKey != "" {
		request.Header.Set("Idempotency-Key", idempotencyKey)
	}
	return c.httpClient().Do(request)
}

type envelope struct {
	Data  json.RawMessage `json:"data"`
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func readEnvelope(response *http.Response) (json.RawMessage, error) {
	defer response.Body.Close()
	var payload envelope
	decoder := json.NewDecoder(io.LimitReader(response.Body, 8<<20))
	_ = decoder.Decode(&payload)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, &APIError{Status: response.StatusCode, Message: payload.Error.Message}
	}
	return payload.Data, nil
}

// Publish 发布一条消息；Kind 为空表示 event。Payload 会被压缩为 JSON 正文。
func (c *Client) Publish(ctx context.Context, topic string, input PublishInput) (*Message, error) {
	if !validTopic(topic) {
		return nil, errors.New("hub: invalid topic")
	}
	response, err := c.do(ctx, http.MethodPost, "/api/v1/hub/topics/"+url.PathEscape(topic)+"/messages", input, input.IdempotencyKey)
	if err != nil {
		return nil, err
	}
	data, err := readEnvelope(response)
	if err != nil {
		return nil, err
	}
	var message Message
	if err := json.Unmarshal(data, &message); err != nil {
		return nil, fmt.Errorf("hub: decode message: %w", err)
	}
	return &message, nil
}

// PublishState 写入一个状态槽位；同 key 后写覆盖前写，最新值常驻。
func (c *Client) PublishState(ctx context.Context, topic, key string, value any, idempotencyKey string) (*Message, error) {
	if !validKey(key) {
		return nil, errors.New("hub: invalid state key")
	}
	return c.Publish(ctx, topic, PublishInput{
		Kind:           "state",
		Key:            key,
		Payload:        value,
		IdempotencyKey: idempotencyKey,
	})
}

// Reply 发布一条 result，携带请求的 correlation_id。
func (c *Client) Reply(ctx context.Context, topic, correlationID string, value any) (*Message, error) {
	if strings.TrimSpace(correlationID) == "" {
		return nil, errors.New("hub: correlation ID is required")
	}
	return c.Publish(ctx, topic, PublishInput{Kind: "result", CorrelationID: correlationID, Payload: value})
}

// GetState 读取状态槽位的最新值。
func (c *Client) GetState(ctx context.Context, topic, key string) (*Message, error) {
	if !validTopic(topic) || !validKey(key) {
		return nil, errors.New("hub: invalid topic or state key")
	}
	response, err := c.do(ctx, http.MethodGet, "/api/v1/hub/topics/"+url.PathEscape(topic)+"/state/"+url.PathEscape(key), nil, "")
	if err != nil {
		return nil, err
	}
	if response.StatusCode == http.StatusNotFound {
		response.Body.Close()
		return nil, ErrNotFound
	}
	data, err := readEnvelope(response)
	if err != nil {
		return nil, err
	}
	var message Message
	if err := json.Unmarshal(data, &message); err != nil {
		return nil, fmt.Errorf("hub: decode state: %w", err)
	}
	return &message, nil
}

// States 返回主题下所有状态槽位的最新值（按槽位名排序）。
func (c *Client) States(ctx context.Context, topic string) ([]Message, error) {
	if !validTopic(topic) {
		return nil, errors.New("hub: invalid topic")
	}
	response, err := c.do(ctx, http.MethodGet, "/api/v1/hub/topics/"+url.PathEscape(topic)+"/state", nil, "")
	if err != nil {
		return nil, err
	}
	data, err := readEnvelope(response)
	if err != nil {
		return nil, err
	}
	var page struct {
		States []Message `json:"states"`
		Count  int       `json:"count"`
	}
	if err := json.Unmarshal(data, &page); err != nil {
		return nil, fmt.Errorf("hub: decode states: %w", err)
	}
	return page.States, nil
}

// Messages 拉取 seq > after 的消息（升序），返回下一条的游标。
func (c *Client) Messages(ctx context.Context, topic string, after int64, kind string, limit int) ([]Message, int64, error) {
	if !validTopic(topic) {
		return nil, 0, errors.New("hub: invalid topic")
	}
	query := url.Values{}
	query.Set("after", strconv.FormatInt(after, 10))
	if kind != "" {
		query.Set("kind", kind)
	}
	if limit > 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	response, err := c.do(ctx, http.MethodGet, "/api/v1/hub/topics/"+url.PathEscape(topic)+"/messages?"+query.Encode(), nil, "")
	if err != nil {
		return nil, 0, err
	}
	data, err := readEnvelope(response)
	if err != nil {
		return nil, 0, err
	}
	var page struct {
		Messages []Message `json:"messages"`
		Next     int64     `json:"next"`
	}
	if err := json.Unmarshal(data, &page); err != nil {
		return nil, 0, fmt.Errorf("hub: decode messages: %w", err)
	}
	return page.Messages, page.Next, nil
}

func validTopic(topic string) bool {
	topic = strings.TrimSpace(topic)
	if topic == "" || len(topic) > 64 {
		return false
	}
	for _, r := range topic {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.':
		default:
			return false
		}
	}
	return true
}

func validKey(key string) bool {
	key = strings.TrimSpace(key)
	if key == "" || len(key) > 64 {
		return false
	}
	for _, r := range key {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.' || r == ':':
		default:
			return false
		}
	}
	return true
}

// Subscription 是持续的订阅流；关闭时取消上下文即可。
type Subscription struct {
	// Messages 只出普通消息（新发布的事件、状态、命令、回执）。
	Messages chan Message
	// Events 出状态控制事件（已读 / 取消已读 / 钉住 / 归档 / 删除）。它们与普通
	// 消息共用 `event: message` 帧、靠 data 里的 event 字段区分，且没有可续传的
	// 序号——不要拿它们的 id 当 Last-Event-ID。
	//
	// 不消费这个通道不会阻塞订阅：缓冲满后新事件被丢弃，订阅继续。
	Events chan Message
	Errors chan error

	opened     chan struct{}
	openedOnce sync.Once
}

// SubscribeOptions 调整订阅行为。默认只推送实时消息，不回放历史。
type SubscribeOptions struct {
	// Since 是起始内部序号；大于 0 时回放该序号之后的历史。
	Since int64
	// FromStart 从最早开始回放；与 Since 同时给出时以 Since 为准。
	FromStart bool
	// ReconnectBackoff 是断线重连的初始等待时间，默认 1s（指数增长到 30s）。
	ReconnectBackoff time.Duration
}

// RequestOptions 调整命令请求。
type RequestOptions struct {
	// ReplyTopic 是回执主题；默认与命令主题相同。
	ReplyTopic string
	Timeout    time.Duration
	Priority   int
	Tags       []string
}

// Subscribe 订阅主题：先回放 since 之后的消息，再持续推送。
// 断线后自动携带 Last-Event-ID 重连；极小概率的重复由客户端按 ID 去重。
// 普通消息进 Messages，状态控制事件进 Events，两者不会混流。
func (c *Client) Subscribe(ctx context.Context, topic string, options SubscribeOptions) (*Subscription, error) {
	if !validTopic(topic) {
		return nil, errors.New("hub: invalid topic")
	}
	subscription := &Subscription{
		Messages: make(chan Message, 64),
		Events:   make(chan Message, 32),
		Errors:   make(chan error, 8),
		opened:   make(chan struct{}),
	}
	go c.runSubscription(ctx, topic, options, subscription)
	// 等流真正建立再返回：否则紧随其后的 Publish 可能漏掉回执。
	select {
	case <-subscription.opened:
		return subscription, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) runSubscription(ctx context.Context, topic string, options SubscribeOptions, subscription *Subscription) {
	defer close(subscription.Messages)
	defer close(subscription.Events)
	since := options.Since
	lastID := ""
	seen := newRecentSet(4096)
	backoff := options.ReconnectBackoff
	if backoff <= 0 {
		backoff = time.Second
	}
	for {
		if ctx.Err() != nil {
			return
		}
		query := url.Values{}
		if since > 0 {
			query.Set("since", strconv.FormatInt(since, 10))
		} else if options.FromStart {
			query.Set("since", "0")
		}
		path := "/api/v1/hub/topics/" + url.PathEscape(topic) + "/events"
		if encoded := query.Encode(); encoded != "" {
			path += "?" + encoded
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+path, nil)
		if err != nil {
			return
		}
		request.Header.Set("Authorization", "Bearer "+c.Token)
		request.Header.Set("Accept", "text/event-stream")
		if lastID != "" {
			request.Header.Set("Last-Event-ID", lastID)
		}
		response, err := c.streamClient().Do(request)
		if err == nil && response.StatusCode == http.StatusOK {
			backoff = time.Second
			if err := c.consumeStream(ctx, response, subscription, seen, &lastID); err != nil && ctx.Err() == nil {
				select {
				case subscription.Errors <- err:
				default:
				}
			}
		} else {
			if err == nil {
				subscription.Errors <- &APIError{Status: response.StatusCode, Message: "subscribe failed"}
				response.Body.Close()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// streamClient 去掉整体超时：SSE 是长连接，生命周期由 context 控制。
func (c *Client) streamClient() *http.Client {
	base := c.httpClient()
	clone := *base
	clone.Timeout = 0
	return &clone
}

func (c *Client) consumeStream(ctx context.Context, response *http.Response, subscription *Subscription, seen *recentSet, lastID *string) error {
	defer response.Body.Close()
	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 64*1024), 4<<20)
	var id, event string
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "id: "):
			id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			payload := strings.TrimPrefix(line, "data: ")
			if event == "open" {
				subscription.openedOnce.Do(func() { close(subscription.opened) })
				continue
			}
			if event == "message" {
				var message Message
				if err := json.Unmarshal([]byte(payload), &message); err != nil {
					continue
				}
				// 状态控制事件与普通消息共用 `event: message` 帧，靠 data 里的 event
				// 字段区分。它们没有可续传的序号，id 是新生成的广播 id：一旦拿它更新
				// lastID，重连时服务端按 id 查不到序号，会退化成"只推实时"，断线窗口
				// 的消息就静默丢了。所以这里既不更新 lastID，也不进 Messages。
				if message.IsControl() {
					select {
					case subscription.Events <- message:
					default:
					}
					continue
				}
				messageID := message.ID
				if messageID == "" {
					messageID = id
				}
				if messageID != "" && seen.has(messageID) {
					continue
				}
				if messageID != "" {
					seen.add(messageID)
					*lastID = messageID
				}
				select {
				case subscription.Messages <- message:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		case line == "":
			id, event = "", ""
		}
	}
	return scanner.Err()
}

// Request 发送一条 command 并等待同 correlation_id 的 result 回执。
// 回执默认发布在同一主题，也可用 ReplyTopic 指向专门的回执主题。
func (c *Client) Request(ctx context.Context, topic string, payload any, options RequestOptions) (*Message, error) {
	replyTopic := strings.TrimSpace(options.ReplyTopic)
	if replyTopic == "" {
		replyTopic = topic
	}
	timeout := options.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	subscription, err := c.Subscribe(requestCtx, replyTopic, SubscribeOptions{ReconnectBackoff: 200 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	correlation := newCorrelationID()
	if _, err := c.Publish(requestCtx, topic, PublishInput{
		Kind:          "command",
		CorrelationID: correlation,
		Payload:       payload,
		Priority:      options.Priority,
		Tags:          options.Tags,
	}); err != nil {
		return nil, err
	}
	for {
		select {
		case message, ok := <-subscription.Messages:
			if !ok {
				return nil, errors.New("hub: subscription closed before reply")
			}
			if message.Kind == "result" && message.CorrelationID == correlation {
				return &message, nil
			}
		case <-requestCtx.Done():
			return nil, fmt.Errorf("hub: request timed out after %s (correlation %s)", timeout, correlation)
		}
	}
}

func newCorrelationID() string {
	buf := make([]byte, 12)
	if _, err := rand.Read(buf); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(buf)
}

// recentSet 是固定窗口的 ID 去重集合，避免长时间订阅无限增长。
type recentSet struct {
	limit int
	order []string
	set   map[string]struct{}
}

func newRecentSet(limit int) *recentSet {
	return &recentSet{limit: limit, set: make(map[string]struct{}, limit)}
}

func (s *recentSet) has(id string) bool {
	_, ok := s.set[id]
	return ok
}

func (s *recentSet) add(id string) {
	if _, ok := s.set[id]; ok {
		return
	}
	s.set[id] = struct{}{}
	s.order = append(s.order, id)
	if len(s.order) > s.limit {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.set, oldest)
	}
}
