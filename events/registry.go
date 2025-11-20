package event

import (
	"encoding/binary"
	"log"

	"github.com/riferrei/srclient"
)

type Registry struct {
	client *srclient.SchemaRegistryClient
}

var registry *Registry

const registryURL = "http://localhost:8081"

var schemaCache = make(map[string][]byte)

func InitRegistry() {
	if registry != nil {
		return
	}
	registry = &Registry{
		client: srclient.CreateSchemaRegistryClient(registryURL),
	}
	log.Println("Schema Registry client initialized")
}

func GetRegistry() *Registry {
	if registry == nil {
		InitRegistry()
	}
	return registry
}

func schemaIDToBytes(id int32) []byte {
	bytes := make([]byte, 4)
	binary.BigEndian.PutUint32(bytes, uint32(id))
	return bytes
}

func (r *Registry) GetSchemaID(subject, jsonSchema string) []byte {
	if cached, ok := schemaCache[subject]; ok {
		return cached
	}

	latest, _ := r.client.GetLatestSchema(subject)
	if latest == nil {
		// First time — register
		created, err := r.client.CreateSchema(subject, jsonSchema, srclient.Json)
		if err != nil {
			log.Fatalf("Failed to register schema %s: %v", subject, err)
		}
		log.Printf("Registered new schema %s version %d (ID %d)", subject, created.Version(), created.ID())
		latest = created
	} else {
		log.Printf("Reusing schema %s version %d (ID %d)", subject, latest.Version(), latest.ID())
	}

	// Cache the 5 bytes: magic byte (0) + schema ID (4 bytes)
	idBytes := schemaIDToBytes(int32(latest.ID()))
	prefix := append([]byte{0}, idBytes...) // ← this is your cached prefix
	schemaCache[subject] = prefix
	return prefix

}
