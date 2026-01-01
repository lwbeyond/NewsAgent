package job

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

const (
	StatusQueued          = "queued"
	StatusRunning         = "running"
	StatusUnderstanding   = "understanding"
	StatusRetrieving      = "retrieving"
	StatusRedditSearching = "reddit_searching"
	StatusGenerating      = "generating"
	StatusRetrying        = "retrying"
	StatusCompleted       = "completed"
	StatusFailed          = "failed"
	StatusDeadLettered    = "dead_lettered"
)

func IsTerminalStatus(status string) bool {
	switch status {
	case StatusCompleted, StatusFailed, StatusDeadLettered:
		return true
	default:
		return false
	}
}

type CreateRequest struct {
	URL                 string   `json:"url"`
	Title               string   `json:"title"`
	Text                string   `json:"text"`
	ImageURLs           []string `json:"image_urls"`
	Style               string   `json:"style"`
	AgentMode           string   `json:"agent_mode"`
	ClientID            string   `json:"client_id"`
	EnableRAG           bool     `json:"enable_rag"`
	EnableReddit        bool     `json:"enable_reddit"`
	EnableExactCache    bool     `json:"enable_exact_cache"`
	EnableSemanticCache bool     `json:"enable_semantic_cache"`
	GenerateImages      bool     `json:"generate_images"`
}

type Record struct {
	ID                  string
	Status              string
	URL                 string
	Title               string
	Text                string
	ImageURLs           []string
	Style               string
	AgentMode           string
	ClientID            string
	EnableRAG           bool
	EnableReddit        bool
	EnableExactCache    bool
	EnableSemanticCache bool
	GenerateImages      bool
	CreatedAt           string
	UpdatedAt           string
}

func (r CreateRequest) Validate() error {
	if strings.TrimSpace(r.URL) == "" && strings.TrimSpace(r.Title) == "" && strings.TrimSpace(r.Text) == "" {
		return errors.New("url, title, or text is required")
	}
	return nil
}

func NewRecord(req CreateRequest) (Record, error) {
	id, err := newID()
	if err != nil {
		return Record{}, err
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	style := strings.TrimSpace(req.Style)
	if style == "" {
		style = "sarcastic"
	}
	agentMode := normalizeAgentMode(req.AgentMode)

	return Record{
		ID:                  id,
		Status:              StatusQueued,
		URL:                 strings.TrimSpace(req.URL),
		Title:               strings.TrimSpace(req.Title),
		Text:                strings.TrimSpace(req.Text),
		ImageURLs:           cleanImageURLs(req.ImageURLs),
		Style:               style,
		AgentMode:           agentMode,
		ClientID:            sanitizeClientID(req.ClientID),
		EnableRAG:           req.EnableRAG,
		EnableReddit:        req.EnableReddit,
		EnableExactCache:    req.EnableExactCache,
		EnableSemanticCache: req.EnableSemanticCache,
		GenerateImages:      req.GenerateImages,
		CreatedAt:           now,
		UpdatedAt:           now,
	}, nil
}

func normalizeAgentMode(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "single_llm", "full_llm":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return "mock"
	}
}

func sanitizeClientID(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "anonymous"
	}
	var builder strings.Builder
	for _, char := range value {
		if (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') || char == '-' || char == '_' {
			builder.WriteRune(char)
		}
	}
	if builder.Len() == 0 {
		return "anonymous"
	}
	return builder.String()
}

func cleanImageURLs(values []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

func RedisKey(id string) string {
	return "job:" + id
}

func EventStreamKey(id string) string {
	return RedisKey(id) + ":events"
}

func RecentJobsKey() string {
	return "jobs:recent"
}

func RecentJobsForClientKey(clientID string) string {
	return "jobs:recent:client:" + sanitizeClientID(clientID)
}

func newID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}

	bytes[6] = (bytes[6] & 0x0f) | 0x40
	bytes[8] = (bytes[8] & 0x3f) | 0x80

	return hex.EncodeToString(bytes[0:4]) + "-" +
		hex.EncodeToString(bytes[4:6]) + "-" +
		hex.EncodeToString(bytes[6:8]) + "-" +
		hex.EncodeToString(bytes[8:10]) + "-" +
		hex.EncodeToString(bytes[10:16]), nil
}
