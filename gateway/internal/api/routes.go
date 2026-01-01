package api

import "net/http"

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.handleRoot)
	mux.HandleFunc("GET /app", s.handleAppRoot)
	mux.Handle("GET /app/", s.handleStatic("app", "/app/"))
	mux.HandleFunc("GET /ops", s.handleOpsRoot)
	mux.Handle("GET /ops/", s.handleStatic("ops", "/ops/"))
	mux.HandleFunc("GET /demo", s.handleDemoRoot)
	mux.HandleFunc("GET /demo/", s.handleDemoRoot)
	mux.HandleFunc("GET /api/sample", s.handleSample)
	mux.HandleFunc("POST /api/article/preview", s.handleArticlePreview)
	mux.HandleFunc("GET /api/ops/status", s.handleOpsStatus)
	mux.HandleFunc("GET /api/ops/runtime-config", s.handleGetRuntimeConfig)
	mux.HandleFunc("PUT /api/ops/runtime-config", s.handlePutRuntimeConfig)
	mux.HandleFunc("DELETE /api/ops/runtime-config", s.handleDeleteRuntimeConfig)
	mux.HandleFunc("GET /api/ops/evaluation", s.handleOpsEvaluation)
	mux.HandleFunc("DELETE /api/ops/recent-jobs", s.handleClearRecentJobs)
	mux.HandleFunc("DELETE /api/ops/semantic-cache", s.handleClearSemanticCache)
	mux.HandleFunc("GET /api/jobs", s.handleListJobs)
	mux.HandleFunc("POST /api/jobs", s.handleCreateJob)
	mux.HandleFunc("GET /api/jobs/{job_id}", s.handleGetJob)
	mux.HandleFunc("POST /api/jobs/{job_id}/requeue", s.handleRequeueJob)
	mux.HandleFunc("GET /api/jobs/{job_id}/events", s.handleJobEvents)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	return loggingMiddleware(mux)
}
