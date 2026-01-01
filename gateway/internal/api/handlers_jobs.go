package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"news-comment-agent/gateway/internal/job"
	"news-comment-agent/gateway/internal/redis"
)

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req job.CreateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	record, err := job.NewRecord(req)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if err := s.saveAndEnqueue(ctx, record); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"job_id": record.ID,
		"status": record.Status,
	})
}

func (s *Server) saveAndEnqueue(ctx context.Context, record job.Record) error {
	imageURLs, err := json.Marshal(record.ImageURLs)
	if err != nil {
		return err
	}

	fields := []string{
		"HSET", job.RedisKey(record.ID),
		"job_id", record.ID,
		"status", record.Status,
		"retry_count", "0",
		"url", record.URL,
		"title", record.Title,
		"text", record.Text,
		"image_urls", string(imageURLs),
		"style", record.Style,
		"agent_mode", record.AgentMode,
		"client_id", record.ClientID,
		"enable_rag", boolString(record.EnableRAG),
		"enable_reddit", boolString(record.EnableReddit),
		"enable_exact_cache", boolString(record.EnableExactCache),
		"enable_semantic_cache", boolString(record.EnableSemanticCache),
		"generate_images", boolString(record.GenerateImages),
		"created_at", record.CreatedAt,
		"updated_at", record.UpdatedAt,
	}

	if _, err := s.redis.Do(ctx, fields...); err != nil {
		return err
	}

	if _, err := s.redis.Do(ctx, "LPUSH", job.RecentJobsKey(), record.ID); err != nil {
		return err
	}
	if _, err := s.redis.Do(ctx, "LTRIM", job.RecentJobsKey(), "0", "99"); err != nil {
		return err
	}
	if record.ClientID != "" {
		clientKey := job.RecentJobsForClientKey(record.ClientID)
		if _, err := s.redis.Do(ctx, "LPUSH", clientKey, record.ID); err != nil {
			return err
		}
		if _, err := s.redis.Do(ctx, "LTRIM", clientKey, "0", "49"); err != nil {
			return err
		}
	}

	if err := s.appendEvent(ctx, record.ID, record.Status, map[string]string{
		"source": "gateway",
	}); err != nil {
		return err
	}

	_, err = s.redis.Do(ctx,
		"XADD", s.cfg.StreamKey, "*",
		"job_id", record.ID,
		"retry_count", "0",
	)
	return err
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	limit := parseLimit(r.URL.Query().Get("limit"), 20, 100)
	listKey := job.RecentJobsKey()
	if clientID := strings.TrimSpace(r.URL.Query().Get("client_id")); clientID != "" {
		listKey = job.RecentJobsForClientKey(clientID)
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	result, err := s.redis.Do(ctx, "LRANGE", listKey, "0", strconv.Itoa(limit-1))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	ids, err := stringSlice(result)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	jobs := make([]map[string]string, 0, len(ids))
	for _, id := range ids {
		payload, err := s.loadJob(ctx, id)
		if err != nil {
			continue
		}
		jobs = append(jobs, payload)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"jobs":  jobs,
		"limit": limit,
	})
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	jobID := strings.TrimSpace(r.PathValue("job_id"))
	if jobID == "" {
		writeError(w, http.StatusBadRequest, "job_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	payload, err := s.loadJob(ctx, jobID)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, errJobNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleRequeueJob(w http.ResponseWriter, r *http.Request) {
	jobID := strings.TrimSpace(r.PathValue("job_id"))
	if jobID == "" {
		writeError(w, http.StatusBadRequest, "job_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	payload, err := s.loadJob(ctx, jobID)
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, errJobNotFound) {
			status = http.StatusNotFound
		}
		writeError(w, status, err.Error())
		return
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := s.redis.Do(
		ctx,
		"HSET", job.RedisKey(jobID),
		"status", job.StatusQueued,
		"retry_count", "0",
		"updated_at", now,
		"requeued_at", now,
		"requeued_by", "ops",
	); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	if err := s.appendEvent(ctx, jobID, job.StatusQueued, map[string]string{
		"source": "ops",
	}); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	if _, err := s.redis.Do(ctx, "XADD", s.cfg.StreamKey, "*", "job_id", jobID, "retry_count", "0"); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	payload["status"] = job.StatusQueued
	payload["updated_at"] = now
	writeJSON(w, http.StatusAccepted, payload)
}

func (s *Server) loadJob(ctx context.Context, jobID string) (map[string]string, error) {
	result, err := s.redis.Do(ctx, "HGETALL", job.RedisKey(jobID))
	if err != nil {
		return nil, err
	}

	payload, err := redis.StringMap(result)
	if err != nil {
		return nil, err
	}
	if len(payload) == 0 {
		return nil, errJobNotFound
	}

	return payload, nil
}

func (s *Server) appendEvent(ctx context.Context, jobID, status string, extra map[string]string) error {
	args := []string{
		"XADD", job.EventStreamKey(jobID), "*",
		"job_id", jobID,
		"status", status,
		"timestamp", time.Now().UTC().Format(time.RFC3339Nano),
	}
	for key, value := range extra {
		args = append(args, key, value)
	}

	_, err := s.redis.Do(ctx, args...)
	return err
}
