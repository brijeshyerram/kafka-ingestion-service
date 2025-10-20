package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	KafkaBrokers []string
	KafkaTopic   string
	S3Bucket     string
	AWSRegion    string

	WorkerCount   int
	BatchSize     int
	FlushInterval time.Duration
	MaxInflight   int

	HttpAddr string
}

func LoadFromEnv() *Config {
	getInt := func(key string, def int) int {
		if v := os.Getenv(key); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				return n
			}
		}
		return def
	}
	getDurMs := func(key string, defMs int) time.Duration {
		if v := os.Getenv(key); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				return time.Duration(n) * time.Millisecond
			}
		}
		return time.Duration(defMs) * time.Millisecond
	}

	brokers := []string{}
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		brokers = strings.Split(b, ",")
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "events"
	}

	s3Bucket := os.Getenv("S3_BUCKET")
	awsRegion := os.Getenv("AWS_REGION")

	return &Config{
		KafkaBrokers:  brokers,
		KafkaTopic:    topic,
		S3Bucket:      s3Bucket,
		AWSRegion:     awsRegion,
		WorkerCount:   getInt("WORKER_COUNT", 16),
		BatchSize:     getInt("BATCH_SIZE", 500),
		FlushInterval: getDurMs("FLUSH_INTERVAL_MS", 200),
		MaxInflight:   getInt("MAX_INFLIGHT", 10000),
		HttpAddr:      defaultStr("HTTP_ADDR", ":8080"),
	}
}

func defaultStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
