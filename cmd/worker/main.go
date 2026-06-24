package main

import (
	"Flash-Sale-Engine/internal/db"
	"Flash-Sale-Engine/internal/kafka"
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	fmt.Println("Starting flash Sale Background Worker Service...")

	if err := db.InitDB(); err != nil {
		log.Fatalf("Critical Error DB: %s", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	kafka.StartConsumer(ctx)

	log.Println("Background worker shut down gracefully.")
}