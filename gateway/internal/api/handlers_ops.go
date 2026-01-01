package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"news-comment-agent/gateway/internal/job"
	"news-comment-agent/gateway/internal/redis"
)

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()

	if _, err := s.redis.Do(ctx, "PING"); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status": "degraded",
			"error":  err.Error(),
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleOpsStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	payload := map[string]any{
		"gateway": map[string]string{
			"status": "ok",
			"port":   s.cfg.Port,
		},
		"config": map[string]any{
			"redis_addr":             s.cfg.RedisAddr,
			"job_stream":             s.cfg.StreamKey,
			"job_group":              s.cfg.GroupName,
			"dead_letter_stream":     s.cfg.DeadLetterStream,
			"llm_backend":            envOrDefault("LLM_BACKEND", "mock"),
			"llm_backend_valid":      isSupportedLLMBackend(envOrDefault("LLM_BACKEND", "mock")),
			"llm_model":              envOrDefault("LLM_MODEL", "Pro/zai-org/GLM-4.7"),
			"llm_base_url":           effectiveLLMBaseURL(),
			"llm_real_call_budget":   envOrDefault("LLM_REAL_CALL_BUDGET", "0"),
			"llm_timeout_ms":         envOrDefault("LLM_TIMEOUT_MS", "180000"),
			"llm_max_tokens":         envOrDefault("LLM_MAX_TOKENS", "1024"),
			"llm_budget_scope":       "per_job",
			"vector_backend":         envOrDefault("VECTOR_BACKEND", "memory"),
			"reddit_search_enabled":  envOrDefault("REDDIT_SEARCH_ENABLED", "true"),
			"enable_article_fetch":   envOrDefault("ENABLE_ARTICLE_FETCH", "true"),
			"image_backend":          envOrDefault("IMAGE_BACKEND", "prompt_only"),
			"image_real_call_budget": envOrDefault("IMAGE_REAL_CALL_BUDGET", "0"),
			"has_proxy":              os.Getenv("HTTPS_PROXY") != "" || os.Getenv("HTTP_PROXY") != "",
			"semantic_cache_enabled": true,
			"has_llm_api_key":        os.Getenv("LLM_API_KEY") != "" || os.Getenv("SILICONFLOW_API_KEY") != "",
		},
	}

	if _, err := s.redis.Do(ctx, "PING"); err != nil {
		payload["redis"] = map[string]any{
			"status": "offline",
			"error":  err.Error(),
		}
		writeJSON(w, http.StatusOK, payload)
		return
	}

	payload["redis"] = map[string]any{"status": "ok"}
	payload["streams"] = s.streamStats(ctx)
	payload["worker_group"] = s.groupStats(ctx)
	payload["cache"] = s.cacheStats(ctx)
	payload["worker_runtime"] = s.workerRuntime(ctx)

	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleGetRuntimeConfig(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	overrides, err := s.loadRuntimeConfig(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"overrides":        overrides,
		"allowed_fields":   runtimeConfigAllowedFields(),
		"restart_required": []string{"vector_backend", "embedding_backend", "comments_path", "chroma_path", "chroma_collection"},
		"note":             "杩欎簺瑕嗙洊椤逛繚瀛樺湪 Redis锛屽彧褰卞搷鍚庣画浠诲姟锛沇orker 閲嶅惎鍚庝粛浼氱户缁鍙?Redis 瑕嗙洊椤广€?",
	})
}

func (s *Server) handlePutRuntimeConfig(w http.ResponseWriter, r *http.Request) {
	var req map[string]any
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	fields, err := normalizeRuntimeConfig(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if len(fields) == 0 {
		writeError(w, http.StatusBadRequest, "no supported runtime config fields")
		return
	}

	args := []string{"HSET", runtimeConfigKey()}
	for key, value := range fields {
		args = append(args, key, value)
	}
	if _, err := s.redis.Do(ctx, args...); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if _, err := s.redis.Do(ctx, "HSET", runtimeConfigKey(), "updated_at", time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	overrides, err := s.loadRuntimeConfig(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"saved":     true,
		"overrides": overrides,
	})
}

func (s *Server) handleDeleteRuntimeConfig(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if _, err := s.redis.Do(ctx, "DEL", runtimeConfigKey()); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cleared": true,
		"key":     runtimeConfigKey(),
	})
}

func (s *Server) handleOpsEvaluation(w http.ResponseWriter, r *http.Request) {
	limit := parseLimit(r.URL.Query().Get("limit"), 50, 100)

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	result, err := s.redis.Do(ctx, "LRANGE", job.RecentJobsKey(), "0", strconv.Itoa(limit-1))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	ids, err := stringSlice(result)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	statusCounts := map[string]int{}
	cacheCounts := map[string]int{}
	llmModeCounts := map[string]int{}
	clientCounts := map[string]int{}
	workerCounts := map[string]int{}
	totalLatency := 0
	latencyCount := 0

	for _, id := range ids {
		payload, err := s.loadJob(ctx, id)
		if err != nil {
			continue
		}
		statusCounts[valueOr(payload["status"], "unknown")]++
		cacheCounts[valueOr(payload["cache_hit"], "n/a")]++
		llmModeCounts[valueOr(payload["llm_mode"], "n/a")]++
		clientCounts[valueOr(payload["client_id"], "anonymous")]++
		workerCounts[valueOr(payload["claimed_by"], "unclaimed")]++
		if latency, err := strconv.Atoi(payload["latency_ms"]); err == nil {
			totalLatency += latency
			latencyCount++
		}
	}

	avgLatency := 0
	if latencyCount > 0 {
		avgLatency = totalLatency / latencyCount
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"sample_size":        len(ids),
		"status_counts":      statusCounts,
		"cache_counts":       cacheCounts,
		"llm_mode_counts":    llmModeCounts,
		"client_counts":      clientCounts,
		"worker_counts":      workerCounts,
		"avg_latency_ms":     avgLatency,
		"evaluation_version": "ops-basic-v1",
	})
}

func (s *Server) handleClearRecentJobs(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if _, err := s.redis.Do(ctx, "DEL", job.RecentJobsKey()); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"cleared": true,
		"key":     job.RecentJobsKey(),
	})
}

func (s *Server) handleClearSemanticCache(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	result, err := s.redis.Do(ctx, "SMEMBERS", "cache:semantic:index")
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	keys, err := stringSlice(result)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	deleted := 0
	for _, key := range keys {
		if _, err := s.redis.Do(ctx, "DEL", key); err == nil {
			deleted++
		}
	}
	if _, err := s.redis.Do(ctx, "DEL", "cache:semantic:index"); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"cleared":      true,
		"index_key":    "cache:semantic:index",
		"deleted_keys": deleted,
	})
}

func (s *Server) streamStats(ctx context.Context) map[string]any {
	stats := map[string]any{
		"job_stream":         s.cfg.StreamKey,
		"dead_letter_stream": s.cfg.DeadLetterStream,
	}
	if value, err := s.redis.Do(ctx, "XLEN", s.cfg.StreamKey); err == nil {
		stats["job_stream_length"] = value
	} else {
		stats["job_stream_error"] = err.Error()
	}
	if value, err := s.redis.Do(ctx, "XLEN", s.cfg.DeadLetterStream); err == nil {
		stats["dead_letter_length"] = value
	} else {
		stats["dead_letter_error"] = err.Error()
	}
	return stats
}

func (s *Server) groupStats(ctx context.Context) map[string]any {
	result, err := s.redis.Do(ctx, "XINFO", "GROUPS", s.cfg.StreamKey)
	if err != nil {
		return map[string]any{
			"status": "not_ready",
			"hint":   "Worker 鍚姩鍚庝細鑷姩鍒涘缓 consumer group銆?",
			"error":  err.Error(),
		}
	}

	groups, err := redisInfoList(result)
	if err != nil {
		return map[string]any{
			"status": "unknown",
			"error":  err.Error(),
		}
	}

	for _, group := range groups {
		if group["name"] == s.cfg.GroupName {
			group["status"] = "ready"
			return group
		}
	}

	return map[string]any{
		"status": "not_ready",
		"hint":   "娌℃湁鎵惧埌閰嶇疆涓殑 JOB_GROUP锛岃纭 Worker 鏄惁浣跨敤鍚屼竴浠?.env銆?",
		"groups": groups,
	}
}

func (s *Server) cacheStats(ctx context.Context) map[string]any {
	stats := map[string]any{}
	if value, err := s.redis.Do(ctx, "SCARD", "cache:semantic:index"); err == nil {
		stats["semantic_index_size"] = value
	} else {
		stats["semantic_index_error"] = err.Error()
	}
	return stats
}

func (s *Server) workerRuntime(ctx context.Context) map[string]any {
	result, err := s.redis.Do(ctx, "HGETALL", "worker:runtime")
	if err != nil {
		return map[string]any{
			"status": "unknown",
			"error":  err.Error(),
		}
	}
	payload, err := redis.StringMap(result)
	if err != nil {
		return map[string]any{
			"status": "unknown",
			"error":  err.Error(),
		}
	}
	if len(payload) == 0 {
		return map[string]any{
			"status": "not_reported",
			"hint":   "Worker 灏氭湭鍐欏叆杩愯鏃堕厤缃紱璇风‘璁?worker 宸插惎鍔ㄣ€?",
		}
	}
	response := map[string]any{"status": "reported"}
	for key, value := range payload {
		response[key] = value
	}
	return response
}

func (s *Server) loadRuntimeConfig(ctx context.Context) (map[string]string, error) {
	result, err := s.redis.Do(ctx, "HGETALL", runtimeConfigKey())
	if err != nil {
		return nil, err
	}
	payload, err := redis.StringMap(result)
	if err != nil {
		return nil, err
	}
	return payload, nil
}

func runtimeConfigKey() string {
	return "ops:runtime_config"
}

func runtimeConfigAllowedFields() []string {
	return []string{
		"llm_backend",
		"llm_model",
		"llm_real_call_budget",
		"llm_timeout_ms",
		"llm_max_tokens",
		"llm_temperature",
		"reddit_search_enabled",
		"rag_min_score",
		"semantic_cache_threshold",
		"image_backend",
		"image_real_call_budget",
	}
}

func normalizeRuntimeConfig(req map[string]any) (map[string]string, error) {
	fields := map[string]string{}
	for _, key := range runtimeConfigAllowedFields() {
		raw, ok := req[key]
		if !ok {
			continue
		}
		value := strings.TrimSpace(fmt.Sprint(raw))
		if value == "" {
			continue
		}
		fields[key] = value
	}

	if backend, ok := fields["llm_backend"]; ok && !isSupportedLLMBackend(backend) {
		return nil, fmt.Errorf("unsupported llm_backend: %s", backend)
	}
	if imageBackend, ok := fields["image_backend"]; ok {
		normalized := strings.ToLower(strings.TrimSpace(imageBackend))
		if normalized != "prompt_only" && normalized != "mock" && normalized != "siliconflow" && normalized != "openai_compatible" {
			return nil, fmt.Errorf("unsupported image_backend: %s", imageBackend)
		}
		fields["image_backend"] = normalized
	}
	for _, key := range []string{"llm_real_call_budget", "llm_timeout_ms", "llm_max_tokens", "image_real_call_budget"} {
		if value, ok := fields[key]; ok {
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 0 {
				return nil, fmt.Errorf("%s must be a non-negative integer", key)
			}
			if key == "llm_timeout_ms" && parsed < 1000 {
				return nil, fmt.Errorf("%s must be at least 1000", key)
			}
			if key == "llm_max_tokens" && parsed < 32 {
				return nil, fmt.Errorf("%s must be at least 32", key)
			}
		}
	}
	for _, key := range []string{"llm_temperature", "rag_min_score", "semantic_cache_threshold"} {
		if value, ok := fields[key]; ok {
			parsed, err := strconv.ParseFloat(value, 64)
			if err != nil || parsed < 0 {
				return nil, fmt.Errorf("%s must be a non-negative number", key)
			}
		}
	}
	for _, key := range []string{"reddit_search_enabled"} {
		if value, ok := fields[key]; ok {
			normalized := strings.ToLower(strings.TrimSpace(value))
			if normalized != "true" && normalized != "false" {
				return nil, fmt.Errorf("%s must be true or false", key)
			}
			fields[key] = normalized
		}
	}
	return fields, nil
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func isSupportedLLMBackend(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "mock", "siliconflow", "openai_compatible":
		return true
	default:
		return false
	}
}

func effectiveLLMBaseURL() string {
	if strings.EqualFold(strings.TrimSpace(envOrDefault("LLM_BACKEND", "mock")), "siliconflow") {
		return "https://api.siliconflow.cn/v1/chat/completions"
	}
	return envOrDefault("LLM_BASE_URL", "https://api.openai.com/v1/chat/completions")
}
