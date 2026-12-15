package hub_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/unraid/apprise-go/hub"
)

func TestPublishStateSendsContract(t *testing.T) {
	var captured map[string]any
	var path, auth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		auth = r.Header.Get("Authorization")
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &captured)
		if r.Header.Get("Idempotency-Key") != "req-1" {
			t.Errorf("缺少幂等键: %q", r.Header.Get("Idempotency-Key"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"id":"m1","topic":"hub","kind":"state","message":"{\"pct\":80}"}}`))
	}))
	defer server.Close()

	client, err := hub.New(server.URL, "tk_test")
	if err != nil {
		t.Fatal(err)
	}
	message, err := client.PublishState(context.Background(), "hub", "battery", map[string]any{"pct": 80}, "req-1")
	if err != nil {
		t.Fatalf("发布状态失败: %v", err)
	}
	if message.ID != "m1" || message.Kind != "state" {
		t.Fatalf("响应解析异常: %+v", message)
	}
	if path != "/api/v1/hub/topics/hub/messages" || auth != "Bearer tk_test" {
		t.Fatalf("请求形状异常: path=%s auth=%s", path, auth)
	}
	if captured["kind"] != "state" || captured["key"] != "battery" {
		t.Fatalf("请求体异常: %+v", captured)
	}
	payload, _ := captured["payload"].(map[string]any)
	if payload["pct"] != float64(80) {
		t.Fatalf("payload 异常: %+v", captured["payload"])
	}
}

func TestGetStateNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"状态槽位不存在"}}`))
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	if _, err := client.GetState(context.Background(), "hub", "missing"); err != hub.ErrNotFound {
		t.Fatalf("404 应映射为 ErrNotFound，得到 %v", err)
	}
}

func TestMessagesCursor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("after") != "7" || r.URL.Query().Get("kind") != "state" {
			t.Errorf("查询参数异常: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{"data":{"messages":[{"id":"m2","kind":"state"}],"next":9}}`))
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	messages, next, err := client.Messages(context.Background(), "hub", 7, "state", 10)
	if err != nil || len(messages) != 1 || next != 9 {
		t.Fatalf("拉取异常: err=%v messages=%d next=%d", err, len(messages), next)
	}
}

func TestSubscribeReplaysAndReconnectsWithLastEventID(t *testing.T) {
	var requests atomic.Int64
	var sawLastEventID atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := requests.Add(1)
		if last := r.Header.Get("Last-Event-ID"); last != "" {
			sawLastEventID.Store(last)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		switch count {
		case 1:
			fmt.Fprint(w, "event: open\ndata: {\"protocol\":1}\n\n")
			fmt.Fprint(w, "id: m1\nevent: message\ndata: {\"id\":\"m1\",\"topic\":\"hub\",\"kind\":\"event\"}\n\n")
		default:
			fmt.Fprint(w, "id: m2\nevent: message\ndata: {\"id\":\"m2\",\"topic\":\"hub\",\"kind\":\"event\"}\n\n")
			fmt.Fprint(w, "id: m3\nevent: message\ndata: {\"id\":\"m3\",\"topic\":\"hub\",\"kind\":\"event\"}\n\n")
			// 让连接保持一会儿，避免客户端立刻重连刷屏。
			time.Sleep(200 * time.Millisecond)
		}
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	subscription, err := client.Subscribe(ctx, "hub", hub.SubscribeOptions{ReconnectBackoff: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	ids := make([]string, 0, 3)
	deadline := time.After(4 * time.Second)
	for len(ids) < 3 {
		select {
		case message := <-subscription.Messages:
			ids = append(ids, message.ID)
		case <-deadline:
			t.Fatalf("订阅超时，已收到 %v", ids)
		}
	}
	if strings.Join(ids, ",") != "m1,m2,m3" {
		t.Fatalf("消息顺序或去重异常: %v", ids)
	}
	if last, _ := sawLastEventID.Load().(string); last != "m1" {
		t.Fatalf("重连应带 Last-Event-ID=m1，得到 %q", last)
	}
	if requests.Load() < 2 {
		t.Fatalf("应至少重连一次，实际请求 %d", requests.Load())
	}
}

func TestControlEventsGoToEventsChannelNotMessages(t *testing.T) {
	var served atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if served.Add(1) == 1 {
			fmt.Fprint(w, "event: open\ndata: {\"protocol\":1}\n\n")
			fmt.Fprint(w, "id: m1\nevent: message\ndata: {\"id\":\"m1\",\"topic\":\"hub\",\"kind\":\"event\",\"event\":\"message\",\"message\":\"hi\"}\n\n")
			fmt.Fprint(w, "id: c1\nevent: message\ndata: {\"id\":\"c1\",\"topic\":\"hub\",\"event\":\"message_clear\",\"sequence_id\":\"s1\"}\n\n")
			fmt.Fprint(w, "id: c2\nevent: message\ndata: {\"id\":\"c2\",\"topic\":\"hub\",\"event\":\"message_unread\",\"sequence_id\":\"s1\"}\n\n")
			fmt.Fprint(w, "id: c3\nevent: message\ndata: {\"id\":\"c3\",\"topic\":\"hub\",\"event\":\"message_update\",\"state\":\"pinned\",\"sequence_id\":\"s1\"}\n\n")
		}
		time.Sleep(150 * time.Millisecond)
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	subscription, err := client.Subscribe(ctx, "hub", hub.SubscribeOptions{ReconnectBackoff: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	var messages, events []hub.Message
	deadline := time.After(3 * time.Second)
	for len(messages) < 1 || len(events) < 3 {
		select {
		case message := <-subscription.Messages:
			messages = append(messages, message)
		case event := <-subscription.Events:
			events = append(events, event)
		case <-deadline:
			t.Fatalf("订阅超时：messages=%d events=%d", len(messages), len(events))
		}
	}
	if messages[0].ID != "m1" {
		t.Fatalf("Messages 应只含普通消息，得到 %v", messages[0].ID)
	}
	// 控制事件不能混进 Messages。
	time.Sleep(200 * time.Millisecond)
	select {
	case extra := <-subscription.Messages:
		t.Fatalf("控制事件不该进 Messages，收到 %+v", extra)
	default:
	}

	got := []string{events[0].Event, events[1].Event, events[2].Event}
	want := []string{"message_clear", "message_unread", "message_update"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("控制事件顺序异常: %v", got)
	}
	if events[2].State != "pinned" {
		t.Fatalf("message_update 应带 state=pinned，得到 %q", events[2].State)
	}
}

func TestControlEventDoesNotPoisonLastEventID(t *testing.T) {
	var requests atomic.Int64
	var sawLastEventID atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := requests.Add(1)
		if last := r.Header.Get("Last-Event-ID"); last != "" {
			sawLastEventID.Store(last)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if count == 1 {
			fmt.Fprint(w, "event: open\ndata: {\"protocol\":1}\n\n")
			fmt.Fprint(w, "id: m1\nevent: message\ndata: {\"id\":\"m1\",\"topic\":\"hub\",\"kind\":\"event\",\"event\":\"message\"}\n\n")
			// 控制事件的 id 是广播 id，服务端按它查不到序号：一旦被当成游标，
			// 重连会退化成"只推实时"，断线窗口的消息静默丢失。
			fmt.Fprint(w, "id: c1\nevent: message\ndata: {\"id\":\"c1\",\"topic\":\"hub\",\"event\":\"message_clear\",\"sequence_id\":\"m1\"}\n\n")
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			return
		}
		fmt.Fprint(w, "id: m2\nevent: message\ndata: {\"id\":\"m2\",\"topic\":\"hub\",\"kind\":\"event\",\"event\":\"message\"}\n\n")
		time.Sleep(200 * time.Millisecond)
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	subscription, err := client.Subscribe(ctx, "hub", hub.SubscribeOptions{ReconnectBackoff: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.After(4 * time.Second)
	for requests.Load() < 2 {
		select {
		case <-subscription.Messages:
		case <-deadline:
			t.Fatalf("订阅没有重连，请求次数 %d", requests.Load())
		}
	}
	if last, _ := sawLastEventID.Load().(string); last != "m1" {
		t.Fatalf("重连应带 Last-Event-ID=m1，得到 %q", last)
	}
}

func TestRequestWaitsForCorrelatedReply(t *testing.T) {
	frames := make(chan string, 4)
	var correlationSeen atomic.Value
	var sinceParam atomic.Value

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/hub/topics/hub/events", func(w http.ResponseWriter, r *http.Request) {
		sinceParam.Store(r.URL.RawQuery)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "event: open\ndata: {\"protocol\":1}\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		for {
			select {
			case frame, ok := <-frames:
				if !ok {
					return
				}
				fmt.Fprint(w, frame)
				if flusher, ok := w.(http.Flusher); ok {
					flusher.Flush()
				}
			case <-r.Context().Done():
				return
			}
		}
	})
	mux.HandleFunc("/api/v1/hub/topics/hub/messages", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		correlation, _ := body["correlation_id"].(string)
		correlationSeen.Store(correlation)
		fmt.Fprintf(w, `{"data":{"id":"cmd-1","topic":"hub","kind":"command","correlation_id":%q}}`, correlation)
		go func() {
			frames <- fmt.Sprintf("id: res-1\nevent: message\ndata: {\"id\":\"res-1\",\"topic\":\"hub\",\"kind\":\"result\",\"correlation_id\":%q,\"message\":\"{\\\"ok\\\":true}\"}\n\n", correlation)
		}()
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	reply, err := client.Request(context.Background(), "hub", map[string]any{"ping": 1}, hub.RequestOptions{Timeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	if reply.Kind != "result" || reply.ID != "res-1" {
		t.Fatalf("回执异常: %+v", reply)
	}
	if correlation, _ := correlationSeen.Load().(string); correlation == "" || reply.CorrelationID != correlation {
		t.Fatalf("correlation 不一致: %q vs %q", correlation, reply.CorrelationID)
	}
	if query, _ := sinceParam.Load().(string); strings.Contains(query, "since=") {
		t.Fatalf("默认订阅不应请求历史回放: %s", query)
	}
}

func TestSubscribeFromStartSetsSinceZero(t *testing.T) {
	var query atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query.Store(r.URL.RawQuery)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "event: open\ndata: {\"protocol\":1}\n\n")
		time.Sleep(150 * time.Millisecond)
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := client.Subscribe(ctx, "hub", hub.SubscribeOptions{FromStart: true}); err != nil {
		t.Fatal(err)
	}
	if got, _ := query.Load().(string); got != "since=0" {
		t.Fatalf("FromStart 应带 since=0，得到 %q", got)
	}
}

func TestStatesSnapshot(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/hub/topics/hub/state" {
			t.Errorf("路径异常: %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"data":{"states":[{"id":"s1","sequence_id":"a","kind":"state","message":"{\"v\":1}"},{"id":"s2","sequence_id":"b","kind":"state","message":"{\"v\":2}"}],"count":2}}`))
	}))
	defer server.Close()

	client, _ := hub.New(server.URL, "tk_test")
	states, err := client.States(context.Background(), "hub")
	if err != nil || len(states) != 2 || states[0].SequenceID != "a" {
		t.Fatalf("状态快照异常: err=%v states=%+v", err, states)
	}
}
