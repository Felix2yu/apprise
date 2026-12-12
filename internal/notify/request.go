package notify

import (
	"io"
	"net/http"
	"strings"
)

type RequestSpec struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

func (r RequestSpec) HTTPRequest() (*http.Request, error) {
	var bodyReader *strings.Reader
	if r.Body != "" {
		bodyReader = strings.NewReader(r.Body)
	} else {
		bodyReader = strings.NewReader("")
	}

	req, err := http.NewRequest(r.Method, r.URL, bodyReader)
	if err != nil {
		return nil, err
	}

	for key, value := range r.Headers {
		req.Header.Set(key, value)
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "*/*")
	}

	return req, nil
}

func SendRequest(spec RequestSpec) error {
	req, err := spec.HTTPRequest()
	if err != nil {
		return err
	}

	resp, err := httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return &HTTPStatusError{StatusCode: resp.StatusCode, Body: responseSnippet(resp.Body)}
	}

	return nil
}

// errorBodyLimit bounds how much of a failed response is surfaced. Services such
// as the chuanyan ingress explain rejections in the body; discarding it leaves
// the user with a bare status code and no way to fix the request.
const errorBodyLimit = 256

func responseSnippet(body io.Reader) string {
	raw, err := io.ReadAll(io.LimitReader(body, errorBodyLimit))
	if err != nil {
		return ""
	}
	return sanitizeSnippet(string(raw))
}

func sanitizeSnippet(value string) string {
	value = strings.Map(func(r rune) rune {
		switch {
		case r == '\n' || r == '\r' || r == '\t':
			return ' '
		case r < 32:
			return -1
		default:
			return r
		}
	}, value)
	value = strings.TrimSpace(value)
	if len(value) > errorBodyLimit {
		value = value[:errorBodyLimit] + "..."
	}
	return value
}

type HTTPStatusError struct {
	StatusCode int
	Body       string
}

func (e *HTTPStatusError) Error() string {
	message := "unexpected status: " + http.StatusText(e.StatusCode)
	if e.Body != "" {
		message += ": " + e.Body
	}
	return message
}
