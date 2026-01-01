package api

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed web/app/* web/ops/*
var webFS embed.FS

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/app/", http.StatusTemporaryRedirect)
}

func (s *Server) handleAppRoot(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/app/", http.StatusTemporaryRedirect)
}

func (s *Server) handleOpsRoot(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/ops/", http.StatusTemporaryRedirect)
}

func (s *Server) handleDemoRoot(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/ops/", http.StatusTemporaryRedirect)
}

func (s *Server) handleStatic(name string, prefix string) http.Handler {
	staticFiles, err := fs.Sub(webFS, "web/"+name)
	if err != nil {
		panic(err)
	}

	fileServer := http.FileServerFS(staticFiles)
	return http.StripPrefix(prefix, fileServer)
}

func (s *Server) handleSample(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"url":        "https://www.ainvest.com/news/apple-100-billion-investment-sparks-market-rally-offers-glimpse-trump-tariff-carveout-framework-2508/",
		"title":      "Apple $100 billion investment sparks market rally and hints at a tariff carve-out playbook",
		"text":       "Apple announced a major U.S. investment plan that markets interpreted as more than capex. Analysts framed it as a strategic move to reduce tariff pressure and create a political shield while preserving supply-chain flexibility. The move also suggests a template other multinationals may copy: spend visibly at home, earn policy breathing room, and let investors price in a lower regulatory risk premium.",
		"image_urls": []string{},
	})
}
