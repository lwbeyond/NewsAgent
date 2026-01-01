package api

import "news-comment-agent/gateway/internal/redis"

type Config struct {
	Port             string
	RedisAddr        string
	StreamKey        string
	GroupName        string
	DeadLetterStream string
}

type Server struct {
	cfg   Config
	redis *redis.Client
}

func NewServer(cfg Config, redisClient *redis.Client) *Server {
	return &Server{cfg: cfg, redis: redisClient}
}
