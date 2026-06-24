package main

import (
	"Flash-Sale-Engine/internal/kafka"
	"Flash-Sale-Engine/internal/limiter"
	"Flash-Sale-Engine/internal/redis"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

type PurchaseRequest struct {
	UserID string `json:"user_id"`
	ItemID string `json:"item_id"`
}

func main() {

	limiter.Init(1)

	err := redis.InitRedis()
	if err != nil {
		log.Fatalf("Critical Error: %s", err)
	}

	kafka.InitKafka()
	
	defer kafka.Writer.Close()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("Server is up"))
	})

	mux.HandleFunc("POST /purchase", handlePurchase)

	port := ":8080"

	fmt.Printf("Flash Sale Engine is loading on port %s...", port)

	err = http.ListenAndServe(port, mux)
	if err != nil {
		log.Fatalf("Server failed to start: %s", err)
	}
}

func handlePurchase(w http.ResponseWriter, r *http.Request) {
	if err := limiter.Acquire(); err != nil{
		http.Error(w, "Server Overload! Too many requests.", http.StatusTooManyRequests)
		return
	}

	defer limiter.Release()

	var req PurchaseRequest

	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		http.Error(w, "Invalid Json Payload", http.StatusBadRequest)
	}

	fmt.Printf("Processing purchase -> User: %s | Item: %s\n", req.UserID, req.ItemID)

	success, err := redis.DecrementInv(r.Context(), req.ItemID)
	if err != nil {
		log.Printf("Redis error: %s", err)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	if !success {
		w.WriteHeader(http.StatusConflict)
		w.Write([]byte(fmt.Sprintf("Sorry, item %s is sold out!\n", req.ItemID)))
		return
	}

	err = kafka.PublishOrderEvent(r.Context(), req.UserID, req.ItemID)
	if err != nil {
		log.Printf("Failed to publish in kafka: %s", err)
		http.Error(w, "Error processing order", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	responseMessage := fmt.Sprintf("Request received for item %s!", req.ItemID)
	w.Write([]byte(responseMessage))
}