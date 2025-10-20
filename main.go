package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"kafka-ingestion-server/config"
	"kafka-ingestion-server/kafka"
	"kafka-ingestion-server/s3dumper"
	"kafka-ingestion-server/server"
	"kafka-ingestion-server/worker"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := config.LoadFromEnv()
	s3d, err := s3dumper.NewS3Dumper(ctx, cfg)
	if err != nil {
		log.Fatalf("failed to init s3 dumper: %v", err)
	}

	prod, err := kafka.NewProducer(cfg, s3d)
	if err != nil {
		log.Fatalf("failed to create kafka producer: %v", err)
	}
	defer prod.Close()

	ingestor := worker.NewIngestor(cfg, prod)

	srv := server.NewServer(cfg, ingestor)
	if err := srv.Start(); err != nil {
		log.Fatalf("failed to start server: %v", err)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Println("shutting down...")

	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("server shutdown error: %v", err)
	}

	ingestor.Stop()
	prod.Flush(10_000)
	if err := s3d.Close(shutdownCtx); err != nil {
		log.Printf("s3 dumper close err: %v", err)
	}

	log.Println("shutdown complete")
}
