package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

var Writer *kafka.Writer

type OrderEvent struct {
	UserID string `json:"user_id"`
	ItemID string `json:"item_id"`
	Status string `json:"status"`
}

func InitKafka() {
	Writer = &kafka.Writer{
		Addr: kafka.TCP("127.0.0.1:9092"),
		Topic: "orders",
		Balancer: &kafka.LeastBytes{},
		AllowAutoTopicCreation: true,  
	}
	fmt.Println("✅Kafka Producer Initialized")
}

func PublishOrderEvent(ctx context.Context, userID, itemID string) error {
	event := OrderEvent{
		UserID: userID,
		ItemID: itemID,
		Status: "RESERVED",
	}

	eventBytes, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("Failed to marshal event: %s", err)
	}

	msg := kafka.Message{
		Key: []byte(userID),
		Value: eventBytes,
	}

	err = Writer.WriteMessages(ctx, msg)
	if err != nil {
		return fmt.Errorf("Failed to write in kafka: %s", err)
	}

	log.Printf("Successfully published order event for user %s", userID)
	return nil
}