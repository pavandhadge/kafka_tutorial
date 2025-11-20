// cmd/register/main.go
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io/ioutil"
	"log"
	"path/filepath"

	"github.com/riferrei/srclient"
)

const registryURL = "http://localhost:8081"

func main() {
	subject := flag.String("subject", "", "Subject name (e.g. orders.created-value)")
	schemaPath := flag.String("file", "", "Path to JSON schema file")
	flag.Parse()

	if *subject == "" || *schemaPath == "" {
		log.Fatal("Usage: go run main.go -subject orders.created-value -file schemas/orders.created-value/v2.json")
	}

	client := srclient.CreateSchemaRegistryClient(registryURL)

	schemaBytes, err := ioutil.ReadFile(*schemaPath)
	if err != nil {
		log.Fatal(err)
	}

	// Optional: pretty print
	var prettyJSON json.RawMessage
	json.Unmarshal(schemaBytes, &prettyJSON)

	created, err := client.CreateSchema(*subject, string(schemaBytes), srclient.Json)
	if err != nil {
		log.Fatalf("Failed to register schema: %v", err)
	}

	fmt.Printf("SUCCESS! Registered schema\n")
	fmt.Printf("Subject : %s\n", *subject)
	fmt.Printf("Version : %d\n", created.Version())
	fmt.Printf("Schema ID : %d\n", created.ID())
	fmt.Printf("\nNow update config.yaml → %s: %d\n", *subject, created.ID())
	fmt.Printf("File: %s\n", filepath.Base(*schemaPath))
}
