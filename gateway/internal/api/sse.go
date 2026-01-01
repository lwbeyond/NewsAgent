package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"news-comment-agent/gateway/internal/job"
	"news-comment-agent/gateway/internal/redis"
)

func (s *Server) handleJobEvents(w http.ResponseWriter, r *http.Request) {
	jobID := strings.TrimSpace(r.PathValue("job_id"))
	if jobID == "" {
		writeError(w, http.StatusBadRequest, "job_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if _, err := s.loadJob(ctx, jobID); err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, errJobNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, err.Error())
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming is not supported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if lastID == "" {
		lastID = strings.TrimSpace(r.URL.Query().Get("since"))
	}
	if lastID == "" {
		lastID = "0-0"
	}

	fmt.Fprintf(w, "retry: %d\n\n", 3000)
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		default:
		}

		readCtx, readCancel := context.WithTimeout(r.Context(), 20*time.Second)
		result, err := s.redis.Do(
			readCtx,
			"XREAD",
			"BLOCK",
			"15000",
			"COUNT",
			"10",
			"STREAMS",
			job.EventStreamKey(jobID),
			lastID,
		)
		readCancel()
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			fmt.Fprintf(w, "event: error\n")
			fmt.Fprintf(w, "data: {\"error\":%q}\n\n", err.Error())
			flusher.Flush()
			return
		}
		if result == nil {
			fmt.Fprint(w, ": keep-alive\n\n")
			flusher.Flush()
			continue
		}

		entries, err := redis.StreamEntries(result)
		if err != nil {
			fmt.Fprintf(w, "event: error\n")
			fmt.Fprintf(w, "data: {\"error\":%q}\n\n", err.Error())
			flusher.Flush()
			return
		}

		for _, entry := range entries {
			payload := map[string]string{
				"id": entry.ID,
			}
			for key, value := range entry.Fields {
				payload[key] = value
			}

			data, err := json.Marshal(payload)
			if err != nil {
				continue
			}

			fmt.Fprintf(w, "id: %s\n", entry.ID)
			fmt.Fprintf(w, "event: %s\n", payload["status"])
			fmt.Fprintf(w, "data: %s\n\n", data)
			lastID = entry.ID
			if job.IsTerminalStatus(payload["status"]) {
				flusher.Flush()
				return
			}
		}
		flusher.Flush()
	}
}
