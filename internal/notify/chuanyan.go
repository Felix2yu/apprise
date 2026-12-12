package notify

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

type ChuanyanTarget struct {
	deliveryTracker
	target       *ParsedURL
	topics       []string
	includeImage bool
	avatarURL    string
	authType     string
	user         string
	password     string
	token        string
	notifyFormat string
	priority     string
	click        string
	tags         []string
	actions      string
	attach       string
	filename     string
}

func NewChuanyanTarget(target *ParsedURL) (*ChuanyanTarget, error) {
	// chuanyan has no public instance: every URL points at a server the caller
	// runs and must name a topic. Silently falling back to a public host would
	// deliver the message somewhere the sender never configured.
	if rawMode := strings.TrimSpace(target.Query["mode"]); rawMode != "" && strings.ToLower(rawMode) != "private" {
		return nil, fmt.Errorf("chuanyan does not support mode=%s", rawMode)
	}
	topics := splitPath(target.Path)
	if len(topics) == 0 {
		return nil, fmt.Errorf("chuanyan requires a topic in the URL path, for example chuanyan://host/topic")
	}
	if !isValidHostname(strings.TrimSpace(target.Host)) {
		return nil, fmt.Errorf("invalid hostname %q for a chuanyan server", target.Host)
	}

	// The server never renders icons, and the default Apprise asset is a remote
	// URL. Default off so messages do not carry an unused external reference.
	includeImage := false
	if rawImage, ok := target.Query["image"]; ok {
		includeImage = parseBool(rawImage, false)
	}

	user := strings.TrimSpace(target.User)
	password := strings.TrimSpace(target.Password)
	token := strings.TrimSpace(target.Query["token"])
	authType := strings.ToLower(strings.TrimSpace(target.Query["auth"]))
	if authType == "" {
		if token != "" {
			authType = "token"
		} else if user != "" {
			authType = "basic"
		}
	}
	if authType == "token" && token == "" {
		if password != "" {
			token = password
		} else if user != "" {
			token = user
		}
	}

	// The chuanyan service has no delay queue and no email receipt path. Sending
	// these headers would be silently ignored server-side, so fail loudly here.
	if value := strings.TrimSpace(target.Query["delay"]); value != "" {
		return nil, fmt.Errorf("chuanyan does not support delay")
	}
	if value := strings.TrimSpace(target.Query["email"]); value != "" {
		return nil, fmt.Errorf("chuanyan does not support email")
	}

	notifyFormat := normalizeNotifyFormat(targetNotifyFormat(target))
	if notifyFormat == "" {
		notifyFormat = "text"
	}

	return &ChuanyanTarget{
		target:       target,
		topics:       topics,
		includeImage: includeImage,
		avatarURL:    strings.TrimSpace(target.Query["avatar_url"]),
		authType:     authType,
		user:         user,
		password:     password,
		token:        token,
		notifyFormat: notifyFormat,
		priority:     strings.TrimSpace(target.Query["priority"]),
		click:        strings.TrimSpace(target.Query["click"]),
		tags:         parseDelimitedList(cmp.Or(target.Query["xtags"], target.Query["tags"])),
		actions:      strings.TrimSpace(target.Query["actions"]),
		attach:       strings.TrimSpace(target.Query["attach"]),
		filename:     strings.TrimSpace(target.Query["filename"]),
	}, nil
}

func (n *ChuanyanTarget) BuildRequest(body, title string, notifyType NotifyType) (RequestSpec, error) {
	if len(n.topics) == 0 {
		return RequestSpec{}, fmt.Errorf("no topics")
	}
	return n.buildRequest(n.topics[0], body, title, notifyType, nil)
}

// buildRequest builds one request. With an attachment the file's bytes are the
// body, the topic moves into the path and the message metadata into the query
// string — chuanyan has no envelope to put a file inside.
func (n *ChuanyanTarget) buildRequest(topic, body, title string, notifyType NotifyType, attachment *Attachment) (RequestSpec, error) {
	urlStr, err := n.notifyURL()
	if err != nil {
		return RequestSpec{}, err
	}

	requestBody := ""
	contentType := "application/json"

	if attachment != nil {
		query := url.Values{}
		query.Set("filename", attachment.Name)
		if title != "" {
			query.Set("title", title)
		}
		if body != "" {
			query.Set("message", body)
		}

		urlStr = strings.TrimRight(urlStr, "/") + "/" + topic + "?" + query.Encode()
		requestBody = string(attachment.Data)
		contentType = ""
	} else {
		payload := map[string]any{
			"topic":   topic,
			"title":   title,
			"message": body,
		}
		if n.attach != "" {
			payload["attach"] = n.attach
			if n.filename != "" {
				payload["filename"] = n.filename
			}
		}

		data, err := json.Marshal(payload)
		if err != nil {
			return RequestSpec{}, err
		}
		requestBody = string(data)
	}

	headers := map[string]string{
		"User-Agent": "Apprise",
		"Accept":     "*/*",
	}
	if contentType != "" {
		headers["Content-Type"] = contentType
	}

	if n.authType == "basic" && n.user != "" {
		pass := n.password
		if pass == "" {
			pass = "None"
		}
		encoded := base64.StdEncoding.EncodeToString([]byte(n.user + ":" + pass))
		headers["Authorization"] = "Basic " + encoded
	} else if n.authType == "token" && n.token != "" {
		headers["Authorization"] = "Bearer " + n.token
	}

	_ = notifyType
	if n.includeImage {
		icon := n.avatarURL
		if icon == "" {
			icon = appriseImageURL(notifyType, "256x256")
		}
		headers["X-Icon"] = icon
	}
	if n.notifyFormat == "markdown" {
		headers["X-Markdown"] = "yes"
	}
	if n.priority != "" && strings.ToLower(n.priority) != "default" {
		headers["X-Priority"] = n.priority
	}
	if n.click != "" {
		headers["X-Click"] = n.click
	}
	if len(n.tags) > 0 {
		headers["X-Tags"] = strings.Join(n.tags, ",")
	}
	if n.actions != "" {
		headers["X-Actions"] = n.actions
	}

	return RequestSpec{
		Method:  "POST",
		URL:     urlStr,
		Headers: headers,
		Body:    requestBody,
	}, nil
}

func (n *ChuanyanTarget) Send(body, title string, notifyType NotifyType) error {
	return n.SendWithAttachments(body, title, notifyType, nil)
}

// SendWithAttachments posts one request per topic, and per file within a topic.
// Only the first attachment of each topic carries the message text; repeating
// it under every attachment would notify twice. A URL with several topics must
// reach all of them -- dropping all but the first silently loses notifications.
func (n *ChuanyanTarget) SendWithAttachments(body, title string, notifyType NotifyType, attachments []Attachment) error {
	if len(n.topics) == 0 {
		return fmt.Errorf("no topics")
	}

	var outcome sendOutcome
	for _, topic := range n.topics {
		if len(attachments) == 0 {
			spec, err := n.buildRequest(topic, body, title, notifyType, nil)
			if err != nil {
				return err
			}
			if err := SendRequest(spec); err != nil {
				return err
			}
			continue
		}

		for index := range attachments {
			messageBody, messageTitle := "", ""
			if index == 0 {
				messageBody, messageTitle = body, title
			}

			spec, err := n.buildRequest(topic, messageBody, messageTitle, notifyType, &attachments[index])
			if err != nil {
				return err
			}
			outcome.record(n.sendTrackedRequestFor(spec, "SendWithAttachments:0", topic, body, title, notifyType, attachments, index))
		}
	}

	return outcome.err()
}

func (n *ChuanyanTarget) notifyURL() (string, error) {
	scheme := "http"
	if strings.ToLower(n.target.Scheme) == "chuanyans" {
		scheme = "https"
	}

	host := n.target.Host
	if host == "" {
		return "", fmt.Errorf("missing host")
	}

	if n.target.Port != 0 {
		host = fmt.Sprintf("%s:%d", host, n.target.Port)
	}

	u := url.URL{Scheme: scheme, Host: host, Path: "/"}
	return u.String(), nil
}
