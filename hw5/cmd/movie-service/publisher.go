package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	moviev1 "hw5/gen/movie/v1"
	"hw5/schemas"
)

const schemaSubject = "movie-events-value"

type schemaInfo struct {
	ID      int `json:"id"`
	Version int `json:"version"`
}

func lookupSchema(ctx context.Context, registryURL string) (schemaInfo, error) {
	body, err := json.Marshal(map[string]string{"schemaType": "PROTOBUF", "schema": schemas.MovieEvent})
	if err != nil {
		return schemaInfo{}, err
	}
	url := strings.TrimRight(registryURL, "/") + "/subjects/" + schemaSubject + "?normalize=true"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return schemaInfo{}, err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return schemaInfo{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return schemaInfo{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return schemaInfo{}, fmt.Errorf("schema lookup: HTTP %d: %s", resp.StatusCode, data)
	}
	var info schemaInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return info, err
	}
	if info.ID <= 0 || info.Version <= 0 {
		return info, fmt.Errorf("registry returned invalid schema id or version")
	}
	return info, nil
}

type publisher struct {
	client *kgo.Client
	schema schemaInfo
}

func newKafkaClient(brokers string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RecordRetries(5),
		kgo.RecordDeliveryTimeout(10*time.Second),
		kgo.ProduceRequestTimeout(5*time.Second),
		kgo.RetryBackoffFn(func(attempt int) time.Duration {
			return 200 * time.Millisecond * time.Duration(1<<min(attempt, 4))
		}),
	)
}

func (p *publisher) publish(ctx context.Context, event *moviev1.MovieEvent) error {
	if err := validateEvent(event); err != nil {
		return err
	}
	value, err := proto.Marshal(event)
	if err != nil {
		return err
	}
	record := &kgo.Record{
		Topic: "movie-events",
		Key:   []byte(event.UserId),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "schema-subject", Value: []byte(schemaSubject)},
			{Key: "schema-id", Value: []byte(strconv.Itoa(p.schema.ID))},
			{Key: "schema-version", Value: []byte(strconv.Itoa(p.schema.Version))},
		},
	}
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		log.Printf("publication failed event_id=%s event_type=%s error=%v", event.EventId, event.EventType, err)
		return err
	}
	log.Printf("published event_id=%s event_type=%s timestamp=%s partition=%d offset=%d",
		event.EventId, event.EventType, event.Timestamp.AsTime().Format(time.RFC3339Nano), record.Partition, record.Offset)
	return nil
}
