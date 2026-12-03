package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/gocql/gocql"
	"github.com/twmb/franz-go/pkg/kgo"
)

type api struct {
	db      store
	kafka   *kgo.Client
	schemas schemas
}

func (a api) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", a.publish)
	mux.HandleFunc("GET /events/{id}", get(a.db.receipt))
	mux.HandleFunc("GET /orders/{id}", get(a.db.order))
	mux.HandleFunc("GET /inventory/products/{id}", get(a.db.total))
	mux.HandleFunc("GET /inventory/products/{id}/zones", get(a.db.productZones))
	mux.HandleFunc("GET /inventory/zones/{id}", get(a.db.zoneStocks))
	mux.HandleFunc("GET /inventory/products/{id}/zones/{zone}", func(w http.ResponseWriter, r *http.Request) {
		s, err := a.db.stock(r.Context(), stockKey{r.PathValue("id"), r.PathValue("zone")})
		reply(w, s, err)
	})
	return mux
}

func get[T any](load func(context.Context, string) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		value, err := load(r.Context(), r.PathValue("id"))
		reply(w, value, err)
	}
}

func reply(w http.ResponseWriter, value any, err error) {
	switch {
	case errors.Is(err, gocql.ErrNotFound):
		http.Error(w, "not found", http.StatusNotFound)
	case err != nil:
		log.Printf("read: %v", err)
		http.Error(w, "Cassandra unavailable", http.StatusServiceUnavailable)
	default:
		writeJSON(w, http.StatusOK, value)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func (a api) publish(w http.ResponseWriter, r *http.Request) {
	var e event
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&e); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "expected one JSON event", http.StatusBadRequest)
		return
	}
	if e.ID == "" {
		e.ID = gocql.TimeUUID().String()
	}
	if e.Timestamp == "" {
		e.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	version := 1
	if e.Type == received {
		version = 2
	}
	if v := r.URL.Query().Get("version"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			http.Error(w, "invalid version", http.StatusBadRequest)
			return
		}
		version = n
	}
	data, err := a.schemas.encode(e, version)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	record := &kgo.Record{Topic: eventsTopic, Key: []byte(e.ID), Value: data}
	if err := a.kafka.ProduceSync(r.Context(), record).FirstErr(); err != nil {
		log.Printf("publish event_id=%s: %v", e.ID, err)
		http.Error(w, "Kafka unavailable", http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"event_id": e.ID, "partition": record.Partition, "offset": record.Offset, "schema_version": version,
	})
}
