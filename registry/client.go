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

type Config struct {
	SchemaIDs map[string]int `yaml:"schema_ids"`
}

var (
	once   sync.Once
	config Config

	client *srclient.SchemaRegistryClient

	// subject → prefix ([]byte)
	prefixCache sync.Map

	// schemaID → *srclient.Schema
	schemaCache sync.Map
)

func init() {
	loadConfig()
	schemaRegistryURL := os.Getenv("SCHEMA_REGISTRY_URL")
	if schemaRegistryURL == "" {
		schemaRegistryURL = "http://localhost:8081"
	}
	client = srclient.CreateSchemaRegistryClient(schemaRegistryURL)
}

func loadConfig() {
	data, err := os.ReadFile("/home/pavan/programming/major project/kafka_tutorial/schema-config.yaml")
	if err != nil {
		log.Fatalf("Failed to read config.yaml: %v", err)
	}
	if err := yaml.Unmarshal(data, &config); err != nil {
		log.Fatalf("Invalid config.yaml: %v", err)
	}
}

// GetPrefix returns Confluent 5-byte header (magic byte + schemaID)
func GetPrefix(subject string) []byte {
	if val, ok := prefixCache.Load(subject); ok {
		return val.([]byte)
	}

	id, exists := config.SchemaIDs[subject]
	if !exists {
		log.Fatalf("Schema ID not found in config.yaml for subject: %s", subject)
	}

	prefix := makePrefix(int32(id))
	prefixCache.Store(subject, prefix)
	return prefix
}

func makePrefix(id int32) []byte {
	bytes := make([]byte, 5)
	bytes[0] = 0 // Magic byte
	binary.BigEndian.PutUint32(bytes[1:], uint32(id))
	return bytes
}

// Deserialize decodes Confluent wire format
func Deserialize(msgValue []byte) (*srclient.Schema, []byte, error) {
	if len(msgValue) < 5 || msgValue[0] != 0 {
		return nil, nil, fmt.Errorf("invalid Confluent wire format")
	}

	schemaID := int(binary.BigEndian.Uint32(msgValue[1:5]))

	// Check cache first
	if cached, ok := schemaCache.Load(schemaID); ok {
		return cached.(*srclient.Schema), msgValue[5:], nil
	}

	schema, err := client.GetSchema(schemaID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to fetch schema ID %d: %w", schemaID, err)
	}

	schemaCache.Store(schemaID, schema)
	return schema, msgValue[5:], nil
}
