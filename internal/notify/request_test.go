package notify_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/unraid/apprise-go/internal/notify"
)

func TestSendRequestSurfacesErrorBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("{\"error\":\"invalid request: delay is not supported\"}\n"))
	}))
	defer server.Close()

	err := notify.SendRequest(notify.RequestSpec{Method: http.MethodPost, URL: server.URL, Body: "{}"})
	if err == nil {
		t.Fatal("expected an error for a 400 response")
	}
	if !strings.Contains(err.Error(), "invalid request: delay is not supported") {
		t.Fatalf("error lost the response body: %q", err)
	}
}
