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

	log.Println("Email Service → waiting for paid orders...")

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

		log.Printf("Received OrderPaid %s | partition %d | offset %d",
			string(msg.Value)[:30]+"...", msg.Partition, msg.Offset)

		if err := processEmailWithRetry(ctx, msg, r, dlqWriter); err != nil {
			log.Printf("Permanent failure — already sent to DLQ")
		}
	}
}

func processEmailWithRetry(ctx context.Context, msg kafka.Message, r *kafka.Reader, dlq *kafka.Writer) error {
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
			// SUCCESS → commit the exact message
			if err := r.CommitMessages(ctx, msg); err != nil {
				log.Printf("Commit failed: %v", err)
			} else {
				log.Printf("Committed offset %d", msg.Offset)
			}
			return nil
		}

		if err.Error() == "simulated transient failure" {
			lastErr = err
			continue
		}
		lastErr = err
		break
	}

	// All retries failed → DLQ + commit
	log.Printf("All retries failed → sending to DLQ: %v", lastErr)
	dlq.WriteMessages(context.Background(), kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: []kafka.Header{
			{Key: "error", Value: []byte(lastErr.Error())},
		},
	})
	r.CommitMessages(ctx, msg) // don't loop forever
	return lastErr
}

func processEmail(msg kafka.Message) error {
	var paid events.OrderPaid
	if err := json.Unmarshal(msg.Value, &paid); err != nil {
		return fmt.Errorf("invalid json: %w", err) // permanent
	}

	// Simulate occasional network failure to email provider
	if rand.Intn(10) == 0 {
		return fmt.Errorf("simulated transient failure")
	}

	// === IDEMPOTENCY — THIS IS THE KEY PART ===
	// In real system:
	// INSERT INTO sent_emails (order_id, payment_id, sent_at)
	// VALUES (?, ?, NOW())
	// ON CONFLICT (order_id) DO NOTHING;
	//
	// If row already exists → we silently skip → no duplicate email
	// If inserted → first time → send email
	log.Printf("Idempotency check passed — sending email for order %s (would be upsert in DB)", paid.OrderID)

	time.Sleep(150 * time.Millisecond)
	fmt.Printf("Sent receipt email for %s → payment %s\n", paid.OrderID, paid.PaymentID)
	return nil
}
