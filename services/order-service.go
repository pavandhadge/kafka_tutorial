package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os/signal"
	"syscall"
	"time"

	event "kafka-tutorial/events"

	"github.com/segmentio/kafka-go"
)

func main() {
	w := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "orders.created",
	})
	defer w.Close()

	fmt.Println("Order Service → generating orders...")

	_, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	event.InitRegistry()
	schemaRegistry := event.GetRegistry()

	for i := 1; i <= 25; i++ {
		order := events.OrderCreated{
			OrderID:    fmt.Sprintf("ORD-%05d", i),
			CustomerID: fmt.Sprintf("cust-%d", i%5), // 5 customers → easy to see ordering
			Total:      float64(23.5) * float64(3434%i) * float64(i/5),
			Items:      []string{"iPhone", "case", "charger"},
		}

		payload, _ := json.Marshal(order)

		w.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(order.CustomerID), // ← guarantees ordering per customer
			Value: payload,
		})

		fmt.Printf("Published OrderCreated → %s (customer %s)\n", order.OrderID, order.CustomerID)
		time.Sleep(600 * time.Millisecond)
	}
}
