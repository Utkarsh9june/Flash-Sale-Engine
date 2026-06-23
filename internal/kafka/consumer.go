package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

func StartConsumer(ctx context.Context) {

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"127.0.0.1:9092"},
		Topic: "orders",
		GroupID: "order-processor-group",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	defer reader.Close()

	log.Println("🚀 Background Worker is alive and listening for Kafka events...")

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

		log.Printf("📥 Consumer Ingested Event -> User: %s | Item: %s | Status: %s", event.UserID, event.ItemID, event.Status)

		err = processOrder(event)
		if err != nil {
			log.Printf("❌ Processing failed for User %s: %v", event.UserID, err)
			continue
		}

		err = reader.CommitMessages(ctx, msg)
		if err != nil {
			log.Printf("Failed to commit message offset: %v", err)
		} else {
			log.Printf("✅ Order safely finalized for User %s", event.UserID)
		}
	}
}

func processOrder(event OrderEvent) error {
	time.Sleep(100 * time.Millisecond)
	return nil
}