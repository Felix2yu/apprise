package notify_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/unraid/apprise-go/internal/notify"
	"github.com/unraid/apprise-go/internal/testutil"
)

// The golden file is the client half of the chuanyan ingress contract. The
// server replays the recorded requests from its own copy; regenerating here and
// forgetting to copy makes the two halves disagree, which is exactly what the
// copy step in docs/protocol.md is meant to catch.
//
// Regenerate with:
//
//	UPDATE_CHUANYAN_GOLDEN=1 go test ./internal/notify -run TestChuanyanGolden
const chuanyanGoldenToken = "tk_contract_test_admin_token"

type chuanyanGoldenAttachment struct {
	Name string `json:"name"`
	Body string `json:"body"`
}

type chuanyanGoldenExpect struct {
	Topic          string   `json:"topic"`
	Title          string   `json:"title,omitempty"`
	Message        string   `json:"message,omitempty"`
	Priority       int      `json:"priority,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	Click          string   `json:"click,omitempty"`
	ContentType    string   `json:"content_type,omitempty"`
	AttachmentName string   `json:"attachment_name,omitempty"`
	AttachmentURL  string   `json:"attachment_url,omitempty"`
}

type chuanyanGoldenCase struct {
	Name        string                     `json:"name"`
	URL         string                     `json:"url"`
	Body        string                     `json:"body"`
	Title       string                     `json:"title"`
	NotifyType  string                     `json:"notify_type,omitempty"`
	Attachments []chuanyanGoldenAttachment `json:"attachments,omitempty"`
	Expect      []chuanyanGoldenExpect     `json:"expect"`
	Requests    []notify.RequestSpec       `json:"requests"`
}

type chuanyanGoldenFile struct {
	Note      string               `json:"note"`
	AuthToken string               `json:"auth_token"`
	Cases     []chuanyanGoldenCase `json:"cases"`
}

func chuanyanGoldenCases() []chuanyanGoldenCase {
	bearer := "chuanyan://notify.example.com/room?token=" + chuanyanGoldenToken
	return []chuanyanGoldenCase{
		{
			Name:  "json-basic",
			URL:   bearer,
			Body:  "hello",
			Title: "hi",
			Expect: []chuanyanGoldenExpect{
				{Topic: "room", Title: "hi", Message: "hello", Priority: 3},
			},
		},
		{
			Name:  "json-metadata",
			URL:   bearer + "&priority=high&xtags=build,deploy&click=https://example.com/run&format=markdown",
			Body:  "# 结果\n- 通过",
			Title: "构建",
			Expect: []chuanyanGoldenExpect{
				{
					Topic: "room", Title: "构建", Message: "# 结果\n- 通过", Priority: 4,
					Tags: []string{"build", "deploy"}, Click: "https://example.com/run",
					ContentType: "text/markdown",
				},
			},
		},
		{
			Name:  "json-remote-attach",
			URL:   bearer + "&attach=https://example.com/report.pdf&filename=report.pdf",
			Body:  "见附件",
			Title: "报告",
			Expect: []chuanyanGoldenExpect{
				{
					Topic: "room", Title: "报告", Message: "见附件", Priority: 3,
					AttachmentName: "report.pdf", AttachmentURL: "https://example.com/report.pdf",
				},
			},
		},
		{
			Name:  "multi-topic",
			URL:   "chuanyan://notify.example.com/room/backup?token=" + chuanyanGoldenToken,
			Body:  "两条都要到",
			Title: "多主题",
			Expect: []chuanyanGoldenExpect{
				{Topic: "room", Title: "多主题", Message: "两条都要到", Priority: 3},
				{Topic: "backup", Title: "多主题", Message: "两条都要到", Priority: 3},
			},
		},
		{
			Name:        "attachment-upload",
			URL:         bearer,
			Body:        "正文",
			Title:       "笔记",
			Attachments: []chuanyanGoldenAttachment{{Name: "note.txt", Body: "attachment bytes"}},
			Expect: []chuanyanGoldenExpect{
				{Topic: "room", Title: "笔记", Message: "正文", Priority: 3, AttachmentName: "note.txt"},
			},
		},
		{
			Name:  "basic-auth",
			URL:   "chuanyan://user:" + chuanyanGoldenToken + "@notify.example.com/room",
			Body:  "basic",
			Title: "basic",
			Expect: []chuanyanGoldenExpect{
				{Topic: "room", Title: "basic", Message: "basic", Priority: 3},
			},
		},
	}
}

func captureChuanyan(t *testing.T, c *chuanyanGoldenCase) []notify.RequestSpec {
	t.Helper()
	parsed, err := notify.ParseURL(c.URL)
	if err != nil {
		t.Fatalf("%s: parse %s: %v", c.Name, c.URL, err)
	}
	target, err := notify.NewTarget(parsed)
	if err != nil {
		t.Fatalf("%s: build target: %v", c.Name, err)
	}
	notifyType := notify.NotifyInfo
	if c.NotifyType != "" {
		parsedType, ok := notify.ParseNotifyType(c.NotifyType)
		if !ok {
			t.Fatalf("%s: unknown notify type %q", c.Name, c.NotifyType)
		}
		notifyType = parsedType
	}
	if len(c.Attachments) == 0 {
		return testutil.CaptureGoRequests(t, func() error {
			return target.Send(c.Body, c.Title, notifyType)
		})
	}
	attachments := make([]notify.Attachment, 0, len(c.Attachments))
	for _, item := range c.Attachments {
		attachments = append(attachments, notify.Attachment{
			Name: item.Name, MIMEType: "text/plain", Data: []byte(item.Body),
		})
	}
	return testutil.CaptureGoRequests(t, func() error {
		return notify.DispatchSend(target, c.Body, c.Title, notifyType, attachments)
	})
}

func TestChuanyanGolden(t *testing.T) {
	file := chuanyanGoldenFile{
		Note:      "Generated by internal/notify/chuanyan_golden_test.go. Copy to chuanyan internal/ingress/testdata/chuanyan_golden.json.",
		AuthToken: chuanyanGoldenToken,
		Cases:     chuanyanGoldenCases(),
	}
	for index := range file.Cases {
		file.Cases[index].Requests = captureChuanyan(t, &file.Cases[index])
	}

	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		t.Fatalf("marshal golden: %v", err)
	}
	data = append(data, '\n')

	path := filepath.Join("testdata", "chuanyan_golden.json")
	if os.Getenv("UPDATE_CHUANYAN_GOLDEN") == "1" {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatalf("create testdata: %v", err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		return
	}

	existing, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (run UPDATE_CHUANYAN_GOLDEN=1 to create it): %v", err)
	}
	if !bytes.Equal(existing, data) {
		t.Fatalf("chuanyan golden is stale: regenerate with UPDATE_CHUANYAN_GOLDEN=1 and copy it to the server repo")
	}
}
