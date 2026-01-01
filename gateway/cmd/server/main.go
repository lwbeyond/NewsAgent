package main

import (
	"log"
	"net/http"
	"os"
	"time"

	"news-comment-agent/gateway/internal/api"
	"news-comment-agent/gateway/internal/redis"
)

func main() {
	cfg := api.Config{
		Port:             envOrDefault("GATEWAY_PORT", "8080"),
		RedisAddr:        envOrDefault("REDIS_ADDR", "localhost:6379"),
		StreamKey:        envOrDefault("JOB_STREAM", "news_comment_jobs"),
		GroupName:        envOrDefault("JOB_GROUP", "ai_workers"),
		DeadLetterStream: envOrDefault("DEAD_LETTER_STREAM", "news_comment_jobs_dead_letter"),
	}

	redisClient := redis.NewClient(redis.Config{
		Addr:    cfg.RedisAddr,
		Timeout: 3 * time.Second,
	})

	server := api.NewServer(cfg, redisClient)

	addr := ":" + cfg.Port
	log.Printf("NewsComment Gateway listening on http://localhost%s", addr)
	if err := http.ListenAndServe(addr, server.Routes()); err != nil {
		log.Fatal(err)
	}
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
