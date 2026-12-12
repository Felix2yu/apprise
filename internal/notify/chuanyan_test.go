package notify_test

import (
	"encoding/base64"
	"encoding/json"
	"net/url"
	"testing"

	"github.com/unraid/apprise-go/internal/notify"
	"github.com/unraid/apprise-go/internal/testutil"
)

// chuanyan is a Go-only copy of ntfy, so its behavior is pinned locally rather
// than against an upstream capture. Replace these expectations when the
// protocol is adjusted.

func newChuanyanTarget(t *testing.T, rawURL string) notify.Sender {
	t.Helper()
	parsed, err := notify.ParseURL(rawURL)
	if err != nil {
		t.Fatalf("parse %s: %v", rawURL, err)
	}
	target, err := notify.NewTarget(parsed)
	if err != nil {
		t.Fatalf("build %s: %v", rawURL, err)
	}
	return target
}

func captureOne(t *testing.T, target notify.Sender, rawURL string) notify.RequestSpec {
	t.Helper()
	specs := testutil.CaptureGoRequests(t, func() error {
		return target.Send("body", "title", notify.NotifyInfo)
	})
	if len(specs) != 1 {
		t.Fatalf("%s: want one request, got %d", rawURL, len(specs))
	}
	return specs[0]
}

func TestChuanyanRequiresTopic(t *testing.T) {
	// No public instance: a URL without a path must fail instead of falling
	// back to some default host.
	parsed, err := notify.ParseURL("chuanyan://topic")
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	if _, err := notify.NewTarget(parsed); err == nil {
		t.Fatal("topic-less URL was accepted")
	}
}

func TestChuanyanRejectsCloudMode(t *testing.T) {
	parsed, err := notify.ParseURL("chuanyan://notify.example.com/room?mode=cloud")
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	if _, err := notify.NewTarget(parsed); err == nil {
		t.Fatal("cloud mode was accepted")
	}
}

func TestChuanyanNeverSendsIcon(t *testing.T) {
	// image 参数已从 chuanyan 移除；即使显式传入也不应产生外链头。
	rawURL := "chuanyan://notify.example.com/room?image=yes&avatar_url=https://example.com/i.png"
	spec := captureOne(t, newChuanyanTarget(t, rawURL), rawURL)
	if spec.Headers["X-Icon"] != "" {
		t.Fatalf("chuanyan must never send X-Icon: %q", spec.Headers["X-Icon"])
	}
	if spec.Headers["Authorization"] != "" {
		t.Fatalf("unauthenticated request carried credentials: %q", spec.Headers["Authorization"])
	}
}

func TestChuanyanPrivateRequest(t *testing.T) {
	rawURL := "chuanyans://alice:secret@notify.example.com:8443/room?format=markdown&priority=high&xtags=one,two&actions=view,https://example.com"
	spec := captureOne(t, newChuanyanTarget(t, rawURL), rawURL)

	if spec.URL != "https://notify.example.com:8443/" {
		t.Fatalf("private URL = %q", spec.URL)
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:secret"))
	if spec.Headers["Authorization"] != wantAuth {
		t.Fatalf("Authorization = %q, want %q", spec.Headers["Authorization"], wantAuth)
	}
	for key, want := range map[string]string{
		"X-Markdown": "yes",
		"X-Priority": "high",
		"X-Tags":     "one,two",
		"X-Actions":  "view,https://example.com",
	} {
		if spec.Headers[key] != want {
			t.Errorf("headers[%s] = %q, want %q", key, spec.Headers[key], want)
		}
	}
	if spec.Headers["X-Icon"] != "" {
		t.Errorf("chuanyan must never send X-Icon: %q", spec.Headers["X-Icon"])
	}
}

func TestChuanyanTokenAuth(t *testing.T) {
	rawURL := "chuanyan://notify.example.com/room?token=abc123"
	spec := captureOne(t, newChuanyanTarget(t, rawURL), rawURL)

	if got := spec.Headers["Authorization"]; got != "Bearer abc123" {
		t.Fatalf("Authorization = %q, want bearer token", got)
	}
}

func TestChuanyanAttachmentRequests(t *testing.T) {
	target := newChuanyanTarget(t, "chuanyan://notify.example.com/topic")
	attachments := []notify.Attachment{
		{Name: "first.txt", MIMEType: "text/plain", Data: []byte("first bytes")},
		{Name: "second.txt", MIMEType: "text/plain", Data: []byte("second bytes")},
	}

	specs := testutil.CaptureGoRequests(t, func() error {
		return notify.DispatchSend(target, "body", "title", notify.NotifyInfo, attachments)
	})
	if len(specs) != 2 {
		t.Fatalf("want one request per attachment, got %d", len(specs))
	}

	firstURL, err := url.Parse(specs[0].URL)
	if err != nil {
		t.Fatalf("parse first URL: %v", err)
	}
	if firstURL.Path != "/topic" {
		t.Errorf("first path = %q, want /topic", firstURL.Path)
	}
	if firstURL.Query().Get("title") != "title" || firstURL.Query().Get("message") != "body" {
		t.Errorf("first request lost the message metadata: %s", firstURL.RawQuery)
	}
	if firstURL.Query().Get("filename") != "first.txt" || specs[0].Body != "first bytes" {
		t.Errorf("first request lost its file: %s / %q", specs[0].URL, specs[0].Body)
	}
	if specs[0].Headers["Content-Type"] != "" {
		t.Errorf("attachment body must not be labelled JSON: %q", specs[0].Headers["Content-Type"])
	}

	secondURL, err := url.Parse(specs[1].URL)
	if err != nil {
		t.Fatalf("parse second URL: %v", err)
	}
	if secondURL.Query().Get("title") != "" || secondURL.Query().Get("message") != "" {
		t.Errorf("second request repeated the message: %s", secondURL.RawQuery)
	}
	if secondURL.Query().Get("filename") != "second.txt" || specs[1].Body != "second bytes" {
		t.Errorf("second request lost its file: %s / %q", specs[1].URL, specs[1].Body)
	}
}

func TestChuanyanRejectsInvalidChoice(t *testing.T) {
	parsed, err := notify.ParseURL("chuanyan://notify.example.com/room?mode=bogus")
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	if _, err := notify.NewTarget(parsed); err == nil {
		t.Fatal("invalid mode was accepted")
	}
}

func TestChuanyanSchemaRegistration(t *testing.T) {
	for _, schema := range []string{"chuanyan", "chuanyans"} {
		if !notify.SupportsSchema(schema) {
			t.Errorf("%s is not supported", schema)
		}
		entry, ok := notify.SchemaEntryForSchema(schema)
		if !ok || entry["service_name"] != "chuanyan" {
			t.Errorf("%s has no chuanyan schema entry: %#v", schema, entry)
		}
	}
}

func TestChuanyanMultiTopic(t *testing.T) {
	target := newChuanyanTarget(t, "chuanyan://notify.example.com/first/second")

	specs := testutil.CaptureGoRequests(t, func() error {
		return target.Send("body", "title", notify.NotifyInfo)
	})
	if len(specs) != 2 {
		t.Fatalf("want one request per topic, got %d", len(specs))
	}

	topics := make([]string, 0, len(specs))
	for _, spec := range specs {
		var body map[string]string
		if err := json.Unmarshal([]byte(spec.Body), &body); err != nil {
			t.Fatalf("decode body %q: %v", spec.Body, err)
		}
		topics = append(topics, body["topic"])
	}
	if topics[0] != "first" || topics[1] != "second" {
		t.Fatalf("topics = %v, want [first second]", topics)
	}
}

func TestChuanyanMultiTopicAttachments(t *testing.T) {
	target := newChuanyanTarget(t, "chuanyan://notify.example.com/first/second")
	attachments := []notify.Attachment{
		{Name: "a.txt", MIMEType: "text/plain", Data: []byte("bytes")},
	}

	specs := testutil.CaptureGoRequests(t, func() error {
		return notify.DispatchSend(target, "body", "title", notify.NotifyInfo, attachments)
	})
	if len(specs) != 2 {
		t.Fatalf("want one request per topic, got %d", len(specs))
	}

	for index, wantPath := range []string{"/first", "/second"} {
		parsed, err := url.Parse(specs[index].URL)
		if err != nil {
			t.Fatalf("parse URL %q: %v", specs[index].URL, err)
		}
		if parsed.Path != wantPath {
			t.Errorf("path[%d] = %q, want %q", index, parsed.Path, wantPath)
		}
		if parsed.Query().Get("title") != "title" || parsed.Query().Get("message") != "body" {
			t.Errorf("topic %s lost its message metadata: %s", wantPath, parsed.RawQuery)
		}
	}
}

func TestChuanyanRejectsUnsupportedOptions(t *testing.T) {
	for _, rawURL := range []string{
		"chuanyan://notify.example.com/room?delay=30m",
		"chuanyan://notify.example.com/room?email=alerts@example.com",
	} {
		parsed, err := notify.ParseURL(rawURL)
		if err != nil {
			t.Fatalf("parse %s: %v", rawURL, err)
		}
		if _, err := notify.NewTarget(parsed); err == nil {
			t.Fatalf("%s was accepted, want an explicit error", rawURL)
		}
	}
}
