package notify

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

// chuanyanCloudURL is copied from ntfy as the starting endpoint. Replace it
// when the chuanyan service's own cloud URL is settled.
const chuanyanCloudURL = "https://ntfy.sh/"

type ChuanyanMode string

const (
	ChuanyanModeCloud   ChuanyanMode = "cloud"
	ChuanyanModePrivate ChuanyanMode = "private"
)

type ChuanyanTarget struct {
	deliveryTracker
	target       *ParsedURL
	mode         ChuanyanMode
	topics       []string
	includeImage bool
	avatarURL    string
	authType     string
	user         string
	password     string
	token        string
	notifyFormat string
	priority     string
	delay        string
	click        string
	email        string
	tags         []string
	actions      string
	attach       string
	filename     string
}

func NewChuanyanTarget(target *ParsedURL) (*ChuanyanTarget, error) {
	mode := ChuanyanModePrivate
	if rawMode, ok := target.Query["mode"]; ok && rawMode != "" {
		switch strings.ToLower(rawMode) {
		case string(ChuanyanModeCloud):
			mode = ChuanyanModeCloud
		case string(ChuanyanModePrivate):
			mode = ChuanyanModePrivate
		}
	}

	topics := splitPath(target.Path)
	if len(topics) == 0 {
		mode = ChuanyanModeCloud
		if target.Host != "" {
			topics = []string{target.Host}
		}
	}

	// Private mode addresses a server the caller runs, so the host has to be a
	// hostname. Cloud mode does not care -- there the authority is a topic, so
	// the check would be wrong applied to the schema as a whole. It also has to
	// come after the mode is settled: a URL with no topics falls back to cloud,
	// and judging it while it still looked private rejected chuanyan:// itself.
	if mode == ChuanyanModePrivate && !isValidHostname(strings.TrimSpace(target.Host)) {
		return nil, fmt.Errorf("invalid hostname %q for a private chuanyan server", target.Host)
	}

	includeImage := true
	if rawImage, ok := target.Query["image"]; ok {
		includeImage = parseBool(rawImage, true)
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

	notifyFormat := normalizeNotifyFormat(targetNotifyFormat(target))
	if notifyFormat == "" {
		notifyFormat = "text"
	}

	return &ChuanyanTarget{
		target:       target,
		mode:         mode,
		topics:       topics,
		includeImage: includeImage,
		avatarURL:    strings.TrimSpace(target.Query["avatar_url"]),
		authType:     authType,
		user:         user,
		password:     password,
		token:        token,
		notifyFormat: notifyFormat,
		priority:     strings.TrimSpace(target.Query["priority"]),
		delay:        strings.TrimSpace(target.Query["delay"]),
		click:        strings.TrimSpace(target.Query["click"]),
		email:        strings.TrimSpace(target.Query["email"]),
		tags:         parseDelimitedList(cmp.Or(target.Query["xtags"], target.Query["tags"])),
		actions:      strings.TrimSpace(target.Query["actions"]),
		attach:       strings.TrimSpace(target.Query["attach"]),
		filename:     strings.TrimSpace(target.Query["filename"]),
	}, nil
}

func (n *ChuanyanTarget) BuildRequest(body, title string, notifyType NotifyType) (RequestSpec, error) {
	return n.buildRequest(body, title, notifyType, nil)
}

// buildRequest builds one request. With an attachment the file's bytes are the
// body, the topic moves into the path and the message metadata into the query
// string — chuanyan has no envelope to put a file inside.
func (n *ChuanyanTarget) buildRequest(body, title string, notifyType NotifyType, attachment *Attachment) (RequestSpec, error) {
	if len(n.topics) == 0 {
		return RequestSpec{}, fmt.Errorf("no topics")
	}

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

		urlStr = strings.TrimRight(urlStr, "/") + "/" + n.topics[0] + "?" + query.Encode()
		requestBody = string(attachment.Data)
		contentType = ""
	} else {
		payload := map[string]any{
			"topic":   n.topics[0],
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

	if n.mode == ChuanyanModePrivate {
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
	if n.delay != "" {
		headers["X-Delay"] = n.delay
	}
	if n.click != "" {
		headers["X-Click"] = n.click
	}
	if n.email != "" {
		headers["X-Email"] = n.email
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

// SendWithAttachments posts one request per file. Only the first carries the
// message text; repeating it under every attachment would notify twice.
func (n *ChuanyanTarget) SendWithAttachments(body, title string, notifyType NotifyType, attachments []Attachment) error {
	var outcome sendOutcome
	if len(attachments) == 0 {
		spec, err := n.buildRequest(body, title, notifyType, nil)
		if err != nil {
			return err
		}

		return SendRequest(spec)
	}

	for index := range attachments {
		messageBody, messageTitle := "", ""
		if index == 0 {
			messageBody, messageTitle = body, title
		}

		spec, err := n.buildRequest(messageBody, messageTitle, notifyType, &attachments[index])
		if err != nil {
			return err
		}
		outcome.record(n.sendTrackedRequestFor(spec, "SendWithAttachments:0", body, title, notifyType, attachments, index))
	}

	return outcome.err()
}

func (n *ChuanyanTarget) notifyURL() (string, error) {
	if n.mode == ChuanyanModeCloud {
		return chuanyanCloudURL, nil
	}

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
