// services/payment-service.go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os/signal"
	"syscall"
	"time"

	"kafka-tutorial/events"
	"kafka-tutorial/registry"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Input: consume pending orders
	orderReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.created",
		GroupID: "payment-service-v1",
	})

	// Output: publish successful payments
	paymentPublisher := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.paid",
	})

	// Fallback: dead-letter queue
	dlqPublisher := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.dlq",
	})

	defer orderReader.Close()
	defer paymentPublisher.Close()
	defer dlqPublisher.Close()

	log.Println("Payment Service → listening for orders.created")

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	for {
		msg, err := orderReader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("Shutting down gracefully...")
				return
			}
			log.Fatalf("Failed to fetch message: %v", err)
		}

		log.Printf("Processing order | partition=%d offset=%d", msg.Partition, msg.Offset)

		if err := handleOrderWithRetries(ctx, msg, orderReader, paymentPublisher, dlqPublisher); err != nil {
			log.Printf("Order processing failed permanently → sent to DLQ: %v", err)
		}
	}
}

func handleOrderWithRetries(
	ctx context.Context,
	msg kafka.Message,
	reader *kafka.Reader,
	paymentPublisher, dlqPublisher *kafka.Writer,
) error {
	const maxAttempts = 5 // includes first try
	var lastError error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			backoff := time.Duration(1<<(attempt-1)) * time.Second
			log.Printf("Attempt %d/%d → retrying in %v", attempt, maxAttempts, backoff)
			time.Sleep(backoff)
		}

		if err := processOrder(ctx, msg, paymentPublisher); err == nil {
			// Success → commit offset
			if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
				log.Printf("Commit failed (non-fatal): %v", commitErr)
			} else {
				log.Printf("Order processed successfully → offset %d committed", msg.Offset)
			}
			return nil
		} else if err.Error() == "transient failure" {
			lastError = err
			continue // retry
		} else {
			lastError = err
			break // permanent failure
		}
	}

	// All attempts exhausted → DLQ
	log.Printf("All %d attempts failed → routing to DLQ: %v", maxAttempts, lastError)
	dlqPublisher.WriteMessages(context.Background(), kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: []kafka.Header{
			{Key: "error", Value: []byte(lastError.Error())},
			{Key: "original_topic", Value: []byte(msg.Topic)},
			{Key: "failure_timestamp", Value: []byte(time.Now().Format(time.RFC3339))},
		},
	})

	// Commit so we don't reprocess forever
	reader.CommitMessages(ctx, msg)
	return lastError
}

func processOrder(ctx context.Context, msg kafka.Message, paymentPublisher *kafka.Writer) error {
	// 1. Schema-aware deserialization
	schema, payload, err := registry.Deserialize(msg.Value)
	if err != nil {
		return fmt.Errorf("schema validation failed: %w", err)
	}

	native, _, err := schema.Codec().NativeFromBinary(payload)
	if err != nil {
		return fmt.Errorf("deserialization error: %w", err)
	}

	jsonBytes, _ := json.Marshal(native)
	var order events.OrderCreated
	if err := json.Unmarshal(jsonBytes, &order); err != nil {
		return fmt.Errorf("invalid payload: %w", err)
	}

	// Simulate transient payment gateway failure
	if rand.Intn(10) == 0 {
		return fmt.Errorf("transient failure")
	}

	time.Sleep(200 * time.Millisecond) // simulate payment processing

	// Publish successful payment event
	paymentEvent := events.OrderPaid{
		OrderID:   order.OrderID,
		PaymentID: "PAY-" + order.OrderID,
		Amount:    order.Total,
	}

	paymentPayload, _ := json.Marshal(paymentEvent)
	paymentPrefix := registry.GetPrefix("orders.paid-value")
	paymentValue := append(paymentPrefix, paymentPayload...)

	if err := paymentPublisher.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key, // preserve ordering per customer
		Value: paymentValue,
	}); err != nil {
		return err // transient → retry
	}

	// Idempotency handled in downstream DB (UPSERT)
	log.Printf("Payment completed for order %s", order.OrderID)
	return nil
}
