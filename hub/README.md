# hub — chuanyan 中枢客户端

应用之间传递事件与状态时使用这个包，而不是 Apprise URL。契约见 chuanyan 仓库 `docs/protocol.md` 第 10 节。

```go
client, _ := hub.New("https://notify.example.com", token)

// 状态：同 key 后写覆盖，最新值常驻
client.PublishState(ctx, "fleet", "battery", map[string]any{"pct": 80}, "")
client.GetState(ctx, "fleet", "battery")

// 事件 / 命令回执
client.Publish(ctx, "fleet", hub.PublishInput{Kind: "event", Title: "部署", Message: "完成"})
client.Reply(ctx, "fleet", correlationID, map[string]any{"ok": true})

// 订阅：默认只推实时；FromStart / Since 控制回放。断线自动带 Last-Event-ID 重连并按 ID 去重。
sub, _ := client.Subscribe(ctx, "fleet", hub.SubscribeOptions{})
for msg := range sub.Messages { /* ... */ }

// 命令往返：发布 command 并等待同一 correlation_id 的 result
reply, err := client.Request(ctx, "fleet", map[string]any{"ping": 1}, hub.RequestOptions{Timeout: 10 * time.Second})
```

对真实实例做端到端校验：

```bash
CHUANYAN_HUB_URL=http://127.0.0.1:8090 \
CHUANYAN_HUB_TOKEN=tk_xxx \
go test ./hub -run TestIntegration -v
```
