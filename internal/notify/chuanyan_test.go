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

func TestChuanyanCloudRequest(t *testing.T) {
	spec := captureOne(t,
		newChuanyanTarget(t, "chuanyan://topic?image=no"),
		"chuanyan://topic?image=no")

	if spec.Method != "POST" || spec.URL != "https://ntfy.sh/" {
		t.Fatalf("unexpected request line: %s %s", spec.Method, spec.URL)
	}
	if spec.Headers["Content-Type"] != "application/json" {
		t.Fatalf("content-type = %q", spec.Headers["Content-Type"])
	}
	if spec.Headers["Authorization"] != "" || spec.Headers["X-Icon"] != "" {
		t.Fatalf("cloud request carried credentials or an icon: %#v", spec.Headers)
	}

	var body map[string]string
	if err := json.Unmarshal([]byte(spec.Body), &body); err != nil {
		t.Fatalf("decode body %q: %v", spec.Body, err)
	}
	for key, want := range map[string]string{"topic": "topic", "title": "title", "message": "body"} {
		if body[key] != want {
			t.Errorf("body[%s] = %q, want %q", key, body[key], want)
		}
	}
}

func TestChuanyanPrivateRequest(t *testing.T) {
	rawURL := "chuanyans://alice:secret@notify.example.com:8443/room?image=no&format=markdown&priority=high&xtags=one,two&actions=view,https://example.com"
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
		t.Errorf("image=no still sent X-Icon: %q", spec.Headers["X-Icon"])
	}
}

func TestChuanyanTokenAuth(t *testing.T) {
	rawURL := "chuanyan://notify.example.com/room?image=no&token=abc123"
	spec := captureOne(t, newChuanyanTarget(t, rawURL), rawURL)

	if got := spec.Headers["Authorization"]; got != "Bearer abc123" {
		t.Fatalf("Authorization = %q, want bearer token", got)
	}
}

func TestChuanyanAttachmentRequests(t *testing.T) {
	target := newChuanyanTarget(t, "chuanyan://topic?image=no")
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
	parsed, err := notify.ParseURL("chuanyan://topic?mode=bogus")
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
