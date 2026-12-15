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

// 状态变更（已读 / 取消已读 / 钉住 / 归档 / 删除）走单独通道；
// 不消费也不会阻塞订阅。
for event := range sub.Events { /* event.Event, event.State */ }

// 命令往返：发布 command 并等待同一 correlation_id 的 result
reply, err := client.Request(ctx, "fleet", map[string]any{"ping": 1}, hub.RequestOptions{Timeout: 10 * time.Second})
```

对真实实例做端到端校验：

```bash
CHUANYAN_HUB_URL=http://127.0.0.1:8090 \
CHUANYAN_HUB_TOKEN=tk_xxx \
go test ./hub -run TestIntegration -v
```

## 控制事件

订阅流里除了普通消息，还有服务端广播的状态变更。它们与普通消息共用 `event: message`
这个 SSE 帧名，靠 `data` 里的 `event` 字段区分，所以 `Message.IsControl()` 才有意义：

| `event` | 含义 | 附带字段 |
|---|---|---|
| `message_clear` | 已读（含整主题已读、过期清除） | `sequence_id` |
| `message_unread` | 取消已读 | `sequence_id` |
| `message_update` | 钉住 / 归档 | `state`：`pinned` / `unpinned` / `archived` / `unarchived` |
| `message_delete` | 删除 | `sequence_id` |

两点必须注意：

- **不要拿控制事件的 `id` 当 `Last-Event-ID`。** 它是广播 id，不落库，服务端按它查不到
  序号，重连会退化成「只推实时」，断线窗口的消息静默丢失。`Subscribe` 已经只在普通消息
  上更新游标。
- **控制事件不进历史。** `/messages` 只返回 `event=message`，断线期间错过的状态变更要靠
  重新读取消息的 `read` / `pinned` / `archived` 字段对齐。
