//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

type event struct {
	EventID         string `json:"event_id"`
	UserID          string `json:"user_id"`
	MovieID         string `json:"movie_id"`
	EventType       string `json:"event_type"`
	Timestamp       string `json:"timestamp"`
	DeviceType      string `json:"device_type"`
	SessionID       string `json:"session_id"`
	ProgressSeconds *int32 `json:"progress_seconds,omitempty"`
}

func TestPipeline(t *testing.T) {
	client := &http.Client{Timeout: 20 * time.Second}
	runID := uuid.NewString()
	startedAt := time.Now().UTC().Add(-5 * time.Minute)
	zero, progress := int32(0), int32(123)
	cases := []struct {
		kind     string
		movie    string
		progress *int32
	}{
		{"VIEW_STARTED", "integration-movie", &zero},
		{"VIEW_FINISHED", "integration-movie", &progress},
		{"SEARCHED", "", nil},
	}
	for i, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			timestamp := startedAt.Add(time.Duration(i) * 123 * time.Second)
			want := event{
				EventID: uuid.NewString(), UserID: "integration-" + runID,
				MovieID: tc.movie, EventType: tc.kind,
				Timestamp: timestamp.Format(time.RFC3339Nano), DeviceType: "DESKTOP",
				SessionID: runID, ProgressSeconds: tc.progress,
			}
			body, err := json.Marshal(want)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Post(env("MOVIE_SERVICE_URL", "http://localhost:8080")+"/events", "application/json", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusCreated {
				t.Fatalf("producer: HTTP %d: %s", resp.StatusCode, data)
			}
			var published struct {
				EventID string `json:"event_id"`
			}
			if err := json.Unmarshal(data, &published); err != nil || published.EventID != want.EventID {
				t.Fatalf("unexpected producer response: %s (error: %v)", data, err)
			}

			want.Timestamp = strconv.FormatInt(timestamp.UnixNano(), 10)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			for {
				got, found, err := findEvent(ctx, client, want.EventID)
				if err != nil {
					t.Fatalf("read ClickHouse: %v", err)
				}
				if found {
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("event changed in transit:\n got: %+v\nwant: %+v", got, want)
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("event %s did not arrive in ClickHouse within 60s", want.EventID)
				case <-time.After(500 * time.Millisecond):
				}
			}
		})
	}
}

func findEvent(ctx context.Context, client *http.Client, id string) (event, bool, error) {
	query := `SELECT event_id, user_id, movie_id, event_type,
		toString(toUnixTimestamp64Nano(timestamp)) AS timestamp,
		device_type, session_id, progress_seconds
		FROM cinema.events WHERE event_id = {id:UUID} LIMIT 1 FORMAT JSONEachRow`
	params := url.Values{"param_id": {id}, "wait_end_of_query": {"1"}}
	endpoint := strings.TrimRight(env("CLICKHOUSE_URL", "http://localhost:8123"), "/") + "/?" + params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(query))
	if err != nil {
		return event{}, false, err
	}
	req.SetBasicAuth(env("CLICKHOUSE_USER", "movie"), env("CLICKHOUSE_PASSWORD", "movie"))
	resp, err := client.Do(req)
	if err != nil {
		return event{}, false, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return event{}, false, err
	}
	if resp.StatusCode != http.StatusOK {
		return event{}, false, fmt.Errorf("HTTP %d: %s", resp.StatusCode, data)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return event{}, false, nil
	}
	var result event
	err = json.Unmarshal(data, &result)
	return result, true, err
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
