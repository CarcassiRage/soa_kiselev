package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

const subject = "movie-events-value"

func main() {
	registryURL := flag.String("registry-url", "http://localhost:8081", "Schema Registry URL")
	schemaPath := flag.String("schema", "schemas/movie/v1/movie_event.proto", "Protobuf schema file")
	flag.Parse()

	if err := register(strings.TrimRight(*registryURL, "/"), *schemaPath); err != nil {
		log.Fatal(err)
	}
}

func register(registryURL, schemaPath string) error {
	schema, err := os.ReadFile(schemaPath)
	if err != nil {
		return fmt.Errorf("read schema: %w", err)
	}

	client := &http.Client{Timeout: 15 * time.Second}
	config := map[string]string{"compatibility": "BACKWARD_TRANSITIVE"}
	if err := request(client, http.MethodPut, registryURL+"/config/"+subject, config, nil); err != nil {
		return fmt.Errorf("set compatibility: %w", err)
	}

	payload := struct {
		SchemaType string `json:"schemaType"`
		Schema     string `json:"schema"`
	}{SchemaType: "PROTOBUF", Schema: string(schema)}

	if err := request(client, http.MethodPost, registryURL+"/subjects/"+subject+"/versions?normalize=true", payload, nil); err != nil {
		return fmt.Errorf("register schema: %w", err)
	}

	var registered struct {
		ID      int `json:"id"`
		Version int `json:"version"`
	}
	if err := request(client, http.MethodPost, registryURL+"/subjects/"+subject+"?normalize=true", payload, &registered); err != nil {
		return fmt.Errorf("look up registered schema: %w", err)
	}
	if registered.ID <= 0 || registered.Version <= 0 {
		return fmt.Errorf("invalid registration: id=%d version=%d", registered.ID, registered.Version)
	}

	log.Printf("subject=%s version=%d schema_id=%d compatibility=BACKWARD_TRANSITIVE", subject, registered.Version, registered.ID)
	return nil
}

func request(client *http.Client, method, url string, body, result any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	data, err = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: HTTP %d: %s", method, url, resp.StatusCode, data)
	}
	if result != nil {
		return json.Unmarshal(data, result)
	}
	return nil
}
