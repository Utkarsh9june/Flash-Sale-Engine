package kafka

import (
	"Flash-Sale-Engine/internal/db"
	"context"
	"encoding/json"
	"log"
	"os"

	"github.com/segmentio/kafka-go"
)

func StartConsumer(ctx context.Context) {

	kafkaAddr := os.Getenv("KAFKA_ADDR")
	if kafkaAddr == "" {
		kafkaAddr = "127.0.0.1:9092"
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{kafkaAddr},
		Topic: "orders",
		GroupID: "order-processor-group",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	defer reader.Close()

	log.Println("Background Worker is alive and listening for Kafka events...")

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil{
			log.Printf("Error fetching message: %s", err)
			return
		}

		var event OrderEvent
		err = json.Unmarshal(msg.Value, &event)
		if err != nil{
			log.Printf("Failed to decode message: %s", err)
			reader.CommitMessages(ctx, msg)
			continue
		}

		log.Printf("Consumer Ingested Event -> User: %s | Item: %s | Status: %s", event.UserID, event.ItemID, event.Status)

		err = db.SaveOrder(event.UserID, event.ItemID, event.Status)
		if err != nil {
			log.Printf("Processing failed for User %s: %v", event.UserID, err)
			continue
		}

		err = reader.CommitMessages(ctx, msg)
		if err != nil {
			log.Printf("Failed to commit message offset: %v", err)
		} else {
			log.Printf("Order safely finalized for User %s", event.UserID)
		}
	}
}