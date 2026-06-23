package main

import (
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	kafka.StartConsumer(ctx)

	log.Println("Background worker shut down gracefully.")
}