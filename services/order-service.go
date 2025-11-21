package main

import (
	"context"
	"encoding/json"
	"fmt"
	"kafka-tutorial/events"
	"kafka-tutorial/registry"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}
	brokerList := strings.Split(brokers, ",")

	w := kafka.NewWriter(kafka.WriterConfig{
		Brokers: brokerList,
		Topic:   "orders.created",
	})
	defer w.Close()

	fmt.Println("Order Service → generating orders...")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	prefix := registry.GetPrefix("orders.created-value")

	for i := 1; i <= 25; i++ {
		order := events.OrderCreated{
			OrderID:    fmt.Sprintf("ORD-%05d", i),
			CustomerID: fmt.Sprintf("cust-%d", i%5), // 5 customers → easy to see ordering
			Total:      float64(23.5) * float64(3434%i) * float64(i/5),
			Items:      []string{"iPhone", "case", "charger"},
		}

		payload, err := json.Marshal(order)
		if err != nil {
			log.Fatal(err)
		}

		// 3. Prepend the 5-byte schema prefix (magic + ID from config)
		valueWithSchema := append(prefix, payload...)

		err = w.WriteMessages(ctx, kafka.Message{
			Key:   []byte(order.CustomerID),
			Value: valueWithSchema, // ← THIS is the key change
		})
		if err != nil {
			log.Printf("Failed to publish: %v", err)
			continue
		}

		fmt.Printf("Published → %s (customer %s) with schema ID\n", order.OrderID, order.CustomerID)
		time.Sleep(600 * time.Millisecond)
	}
}
