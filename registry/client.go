// registry/client.go
package registry

import (
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"sync"

	"github.com/riferrei/srclient"
	"gopkg.in/yaml.v3"
)

const registryURL = "http://localhost:8081"

type Config struct {
	SchemaIDs map[string]int `yaml:"schema_ids"`
}

var (
	once   sync.Once
	config Config
	client *srclient.SchemaRegistryClient
	cache  sync.Map // subject → []byte (5-byte prefix)
)

func init() {
	loadConfig()
	client = srclient.CreateSchemaRegistryClient(registryURL)
}

// Load config.yaml (schema IDs from CI/CD)
func loadConfig() {
	data, err := os.ReadFile("config.yaml")
	if err != nil {
		log.Fatalf("Failed to read config.yaml: %v", err)
	}
	if err := yaml.Unmarshal(data, &config); err != nil {
		log.Fatalf("Invalid config.yaml: %v", err)
	}
}

// Get cached 5-byte prefix (magic + schema ID) — blazing fast
func GetPrefix(subject string) []byte {
	if val, ok := cache.Load(subject); ok {
		return val.([]byte)
	}

	once.Do(func() { /* config loaded in init() */ })

	id, exists := config.SchemaIDs[subject]
	if !exists {
		log.Fatalf("Schema ID not found in config for subject: %s", subject)
	}

	prefix := makePrefix(int32(id))
	cache.Store(subject, prefix)
	return prefix
}

// Convert schema ID → 5-byte Confluent prefix
func makePrefix(id int32) []byte {
	bytes := make([]byte, 5)
	binary.BigEndian.PutUint32(bytes[1:], uint32(id))
	bytes[0] = 0 // magic byte
	return bytes
}

// For consumers: extract schema + payload from message
func Deserialize(msgValue []byte) (*srclient.Schema, []byte, error) {
	if len(msgValue) < 5 || msgValue[0] != 0 {
		return nil, nil, fmt.Errorf("invalid Confluent wire format")
	}

	schemaID := int(binary.BigEndian.Uint32(msgValue[1:5]))
	schema, err := client.GetSchemaByID(schemaID)
	if err != nil {
		return nil, nil, fmt.Errorf("schema not found for ID %d: %w", schemaID, err)
	}

	return schema, msgValue[5:], nil
}
