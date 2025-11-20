// services/email-service.go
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
	"kafka-tutorial/registry" // ← our real registry package

	"github.com/segmentio/kafka-go"
)

func main() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.paid",
		GroupID: "email-service-v1",
	})

	dlqWriter := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.dlq",
	})
	defer r.Close()
	defer dlqWriter.Close()

	log.Println("Email Service → waiting for paid orders with Schema Registry...")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("Shutting down gracefully...")
				return
			}
			log.Fatalf("Fatal error: %v", err)
		}

		log.Printf("Received message | partition %d | offset %d", msg.Partition, msg.Offset)

		if err := processEmailWithRetry(ctx, msg, r, dlqWriter); err != nil {
			log.Printf("Permanent failure — sent to DLQ: %v", err)
		}
	}
}

func processEmailWithRetry(ctx context.Context, msg kafka.Message, r *kafka.Reader, dlqWriter *kafka.Writer) error {
	const maxRetries = 3
	var lastErr error

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<attempt) * time.Second
			log.Printf("Retry %d/%d after %v", attempt, maxRetries, backoff)
			time.Sleep(backoff)
		}

		err := processEmail(msg)
		if err == nil {
			// SUCCESS → commit
			if commitErr := r.CommitMessages(ctx, msg); commitErr != nil {
				log.Printf("Commit failed: %v", commitErr)
			} else {
				log.Printf("Committed offset %d", msg.Offset)
			}
			return nil
		}

		// Transient error → retry
		if err.Error() == "simulated transient failure" {
			lastErr = err
			continue
		}
		lastErr = err
		break
	}

	// Permanent failure → DLQ
	log.Printf("All retries failed → sending to DLQ: %v", lastErr)
	dlqWriter.WriteMessages(context.Background(), kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: []kafka.Header{
			{Key: "error", Value: []byte(lastErr.Error())},
			{Key: "original_topic", Value: []byte(msg.Topic)},
		},
	})
	r.CommitMessages(ctx, msg)
	return lastErr
}

func processEmail(msg kafka.Message) error {
	// ===== THIS IS THE ONLY NEW PART — SCHEMA DESERIALIZATION =====
	schema, payload, err := registry.Deserialize(msg.Value)
	if err != nil {
		return fmt.Errorf("schema validation failed: %w", err) // goes to DLQ
	}

	// Convert native map to JSON bytes
	native, _, err := schema.Codec().NativeFromBinary(payload)
	if err != nil {
		return fmt.Errorf("codec error: %w", err)
	}
	jsonBytes, _ := json.Marshal(native)

	var paid events.OrderPaid
	if err := json.Unmarshal(jsonBytes, &paid); err != nil {
		return fmt.Errorf("unmarshal failed: %w", err)
	}
	// ==============================================================

	// Simulate occasional transient failure
	if rand.Intn(10) == 0 {
		return fmt.Errorf("simulated transient failure")
	}

	// === IDEMPOTENCY (real DB would do this) ===
	log.Printf("Idempotency check passed — sending email for order %s", paid.OrderID)

	time.Sleep(150 * time.Millisecond)
	fmt.Printf("Sent receipt email for %s → payment %s\n", paid.OrderID, paid.PaymentID)
	return nil
}
