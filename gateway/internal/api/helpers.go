package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
)

var errJobNotFound = errors.New("job not found")

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("write response failed: %v", err)
	}
}

func writeError(w http.ResponseWriter, statusCode int, message string) {
	writeJSON(w, statusCode, map[string]string{"error": message})
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s latency_ms=%d", r.Method, r.URL.Path, time.Since(started).Milliseconds())
	})
}

func boolString(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func valueOr(value string, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

func parseLimit(raw string, fallback int, maxValue int) int {
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 {
		return fallback
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func stringSlice(value any) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected redis array, got %T", value)
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("expected string item, got %T", item)
		}
		result = append(result, text)
	}
	return result, nil
}

func redisInfoList(value any) ([]map[string]any, error) {
	items, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("expected redis array, got %T", value)
	}

	groups := make([]map[string]any, 0, len(items))
	for _, rawGroup := range items {
		groupItems, ok := rawGroup.([]any)
		if !ok {
			return nil, fmt.Errorf("expected redis group array, got %T", rawGroup)
		}
		group := make(map[string]any, len(groupItems)/2)
		for i := 0; i+1 < len(groupItems); i += 2 {
			key, ok := groupItems[i].(string)
			if !ok {
				continue
			}
			group[key] = groupItems[i+1]
		}
		groups = append(groups, group)
	}
	return groups, nil
}
