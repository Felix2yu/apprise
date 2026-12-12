package hub_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/unraid/apprise-go/hub"
)

// 对运行中的传言实例做端到端校验。默认跳过：
//
//	CHUANYAN_HUB_URL=http://127.0.0.1:8090 \
//	CHUANYAN_HUB_TOKEN=tk_... \
//	go test ./hub -run TestIntegration -v
//
// 令牌需要 publish 与 subscribe 权限，主题模式覆盖 hubtest。
func TestIntegrationAgainstRunningInstance(t *testing.T) {
	base := os.Getenv("CHUANYAN_HUB_URL")
	token := os.Getenv("CHUANYAN_HUB_TOKEN")
	if base == "" || token == "" {
		t.Skip("set CHUANYAN_HUB_URL and CHUANYAN_HUB_TOKEN to run the integration test")
	}
	client, err := hub.New(base, token)
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	key := fmt.Sprintf("k-%d", time.Now().UnixNano())
	if _, err := client.PublishState(ctx, "hubtest", key, map[string]any{"v": 1}, ""); err != nil {
		t.Fatalf("发布状态失败: %v", err)
	}
	state, err := client.GetState(ctx, "hubtest", key)
	if err != nil || state.Message != `{"v":1}` {
		t.Fatalf("读取状态异常: err=%v message=%q", err, state.Message)
	}
	if _, err := client.PublishState(ctx, "hubtest", key, map[string]any{"v": 2}, ""); err != nil {
		t.Fatalf("更新状态失败: %v", err)
	}
	state, err = client.GetState(ctx, "hubtest", key)
	if err != nil || state.Message != `{"v":2}` {
		t.Fatalf("状态未覆盖: err=%v message=%q", err, state.Message)
	}

	// 快照：应包含该槽位的最新值。
	states, err := client.States(ctx, "hubtest")
	if err != nil {
		t.Fatalf("状态快照失败: %v", err)
	}
	found := false
	for _, snapshot := range states {
		if snapshot.SequenceID == key {
			found = true
			if snapshot.Message != `{"v":2}` {
				t.Fatalf("快照值未更新: %q", snapshot.Message)
			}
		}
	}
	if !found {
		t.Fatalf("快照缺少 %s: %+v", key, states)
	}

	// 回放：至少能看到刚写入的状态。
	replay, err := client.Subscribe(ctx, "hubtest", hub.SubscribeOptions{FromStart: true})
	if err != nil {
		t.Fatalf("回放订阅失败: %v", err)
	}
	select {
	case message := <-replay.Messages:
		if message.Topic != "hubtest" {
			t.Fatalf("回放消息异常: %+v", message)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("回放超时")
	}

	// 命令/回执：起一个响应者，收到 command 就 Reply。
	responderCtx, stopResponder := context.WithCancel(ctx)
	defer stopResponder()
	responder, err := client.Subscribe(responderCtx, "hubtest", hub.SubscribeOptions{})
	if err != nil {
		t.Fatalf("订阅命令失败: %v", err)
	}
	go func() {
		for message := range responder.Messages {
			if message.Kind == "command" && message.CorrelationID != "" {
				_, _ = client.Reply(responderCtx, "hubtest", message.CorrelationID, map[string]any{"echo": message.Message})
			}
		}
	}()

	reply, err := client.Request(ctx, "hubtest", map[string]any{"ping": 1}, hub.RequestOptions{Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("命令请求失败: %v", err)
	}
	if reply.Kind != "result" || reply.CorrelationID == "" {
		t.Fatalf("回执异常: %+v", reply)
	}
}
