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

	"github.com/segmentio/kafka-go"
)

func main() {
	// === Readers & Writers ===
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.created",
		GroupID: "payment-service-v1",
		// No auto-commit!
	})

	paidWriter := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.paid",
	})

	dlqWriter := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.dlq",
	})

	defer reader.Close()
	defer paidWriter.Close()
	defer dlqWriter.Close()

	log.Println("Payment Service started — waiting for orders...")

	// === Graceful shutdown ===
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	for {
		// FetchMessage respects context cancellation → graceful shutdown
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("Shutting down gracefully...")
				return
			}
			log.Fatalf("Fatal error fetching message: %v", err)
		}

		log.Printf("Received order %s | partition %d | offset %d",
			string(msg.Value)[:30]+"...", msg.Partition, msg.Offset)

		// === Process with retry + idempotency ===
		if err := processWithRetry(ctx, msg, reader, paidWriter, dlqWriter); err != nil {
			log.Printf("Permanent failure for order — sent to DLQ: %v", err)
		}
	}
}

func processWithRetry(
	ctx context.Context,
	msg kafka.Message,
	reader *kafka.Reader,
	paidWriter, dlqWriter *kafka.Writer,
) error {
	const maxRetries = 4
	var lastErr error

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<attempt) * time.Second // 1s, 2s, 4s, 8s
			log.Printf("Retry %d/%d after %v — retrying...", attempt, maxRetries, backoff)
			time.Sleep(backoff)
		}

		err := processMessage(ctx, msg, paidWriter)
		if err == nil {
			// SUCCESS → commit and exit
			if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
				log.Printf("Failed to commit offset: %v", commitErr)
				// We still return nil because message was processed successfully
			} else {
				log.Printf("Successfully processed & committed offset %d", msg.Offset)
			}
			return nil
		}

		// Transient error → retry
		if err.Error() == "simulated transient failure" {
			lastErr = err
			continue
		}

		// Permanent error → send to DLQ
		lastErr = err
		break
	}

	// === All retries failed → DLQ ===
	log.Printf("All %d retries failed → sending to DLQ (last error: %v)", maxRetries, lastErr)
	dlqWriter.WriteMessages(context.Background(), kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: []kafka.Header{
			{Key: "error", Value: []byte(lastErr.Error())},
			{Key: "original_topic", Value: []byte(msg.Topic)},
		},
	})

	// Commit so we don’t process forever
	if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
		log.Printf("Failed to commit after DLQ: %v", commitErr)
	}
	return lastErr
}

func processMessage(ctx context.Context, msg kafka.Message, paidWriter *kafka.Writer) error {
	var order events.OrderCreated
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		return fmt.Errorf("invalid JSON: %w", err) // permanent
	}

	// Simulate occasional transient failure
	if rand.Intn(10) == 0 {
		return fmt.Errorf("simulated transient failure")
	}

	// Simulate real work
	time.Sleep(200 * time.Millisecond)

	paid := events.OrderPaid{
		OrderID:   order.OrderID,
		PaymentID: "PAY-" + order.OrderID,
		Amount:    order.Total,
	}
	payload, _ := json.Marshal(paid)

	if err := paidWriter.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key, // preserve ordering
		Value: payload,
	}); err != nil {
		return err // transient → retry
	}

	// === Idempotency note (real DB would do this) ===
	// INSERT INTO payments (order_id, payment_id, amount, status)
	// VALUES (?, ?, ?, 'completed')
	// ON CONFLICT (order_id) DO NOTHING;  -- PostgreSQL
	// This makes duplicates harmless → effectively exactly-once

	log.Printf("Paid %s → published OrderPaid", order.OrderID)
	return nil
}
