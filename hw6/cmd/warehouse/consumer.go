package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func consume(ctx context.Context, kafka *kgo.Client, db store, schemas schemas) error {
	log.Printf("reading %s as warehouse-state-consumer", eventsTopic)
	for ctx.Err() == nil {
		fetches := kafka.PollRecords(ctx, 1)
		for _, failure := range fetches.Errors() {
			log.Printf("fetch partition=%d: %v", failure.Partition, failure.Err)
		}
		for _, r := range fetches.Records() {
			for {
				err := handle(ctx, kafka, db, schemas, r)
				if err == nil {
					break
				}
				log.Printf("retry partition=%d offset=%d: %v", r.Partition, r.Offset, err)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
			if err := kafka.CommitRecords(ctx, r); err != nil {
				return fmt.Errorf("commit partition=%d offset=%d: %w", r.Partition, r.Offset, err)
			}
		}
		kafka.AllowRebalance()
	}
	return ctx.Err()
}

func handle(ctx context.Context, kafka *kgo.Client, db store, schemas schemas, r *kgo.Record) error {
	e, version, err := schemas.decode(r.Value)
	status := "DLQ"
	code := "DECODE_ERROR"
	if err == nil {
		status, err = db.apply(ctx, *e, version, r.Partition, r.Offset)
		var bad *invalidEvent
		switch {
		case errors.As(err, &bad):
			code = "VALIDATION_ERROR"
		case invalidRequest(err):
			code = "CASSANDRA_INVALID_REQUEST"
		case err != nil:
			return err
		}
	}
	if err != nil {
		if err := sendDLQ(ctx, kafka, schemas, r, code, err); err != nil {
			return err
		}
		status = "DLQ"
	}
	id, kind := string(r.Key), "unknown"
	if e != nil {
		id, kind = e.ID, e.Type
	}
	log.Printf("event_id=%s event_type=%s partition=%d offset=%d status=%s", id, kind, r.Partition, r.Offset, status)
	return nil
}

func sendDLQ(ctx context.Context, kafka *kgo.Client, schemas schemas, r *kgo.Record, code string, cause error) error {
	var original map[string]any
	if writer, err := schemas.writer(r.Value); err == nil {
		if err := readAvro(writer.schema, r.Value[5:], &original); err != nil {
			original = nil
		}
	}
	body, err := json.Marshal(map[string]any{
		"original_event":        original,
		"original_value_base64": r.Value,
		"error_reason":          cause.Error(),
		"error_code":            code,
		"failed_at":             time.Now().UTC(),
		"kafka_metadata":        map[string]any{"topic": r.Topic, "partition": r.Partition, "offset": r.Offset},
	})
	if err != nil {
		return err
	}
	return kafka.ProduceSync(ctx, &kgo.Record{Topic: dlqTopic, Key: r.Key, Value: body}).FirstErr()
}
