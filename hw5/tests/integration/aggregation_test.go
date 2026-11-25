//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

type metricRow struct {
	Date       string   `json:"date"`
	Metric     string   `json:"metric"`
	Dimension  string   `json:"dimension"`
	Value      *float64 `json:"value"`
	ComputedAt string   `json:"computed_at"`
}

func TestAggregation(t *testing.T) {
	client := &http.Client{Timeout: 30 * time.Second}
	base := time.Date(2000, 1, 1, 12, 0, 0, 0, time.UTC)
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	add := func(key, user, movie, kind string, day, seconds int) {
		row := map[string]any{
			"event_id": uuid.NewSHA1(uuid.NameSpaceOID, []byte("aggregation-fixture-"+key)).String(),
			"user_id":  "aggregation-test-" + user, "movie_id": movie, "event_type": kind,
			"timestamp":   base.AddDate(0, 0, day).Format("2006-01-02 15:04:05"),
			"device_type": "DESKTOP", "session_id": "aggregation-test-" + key,
			"progress_seconds": seconds,
		}
		if kind == "SEARCHED" {
			row["progress_seconds"] = nil
		}
		if err := encoder.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	add("a-start", "a", "test-a", "VIEW_STARTED", 0, 0)
	add("a-finish", "a", "test-a", "VIEW_FINISHED", 0, 120)
	add("b-start", "b", "test-b", "VIEW_STARTED", 0, 0)
	add("b-finish", "b", "test-b", "VIEW_FINISHED", 0, 240)
	add("c-search", "c", "", "SEARCHED", 0, 0)
	add("a-start", "a", "test-a", "VIEW_STARTED", 0, 0)
	add("a-finish", "a", "test-a", "VIEW_FINISHED", 0, 120)
	add("a-day1", "a", "test-a", "VIEW_STARTED", 1, 0)
	add("a-day7", "a", "test-a", "VIEW_STARTED", 7, 0)
	add("b-day7", "b", "test-b", "VIEW_STARTED", 7, 0)
	add("c-day8", "c", "test-a", "VIEW_STARTED", 8, 0)
	clickhouseRequest(t, client, "INSERT INTO cinema.events FORMAT JSONEachRow", data.Bytes())
	want := map[string]float64{
		"events/": 5, "dau/": 3, "views_started/": 2, "views_finished/": 2,
		"avg_watch_seconds/": 180, "view_conversion/": 1,
		"movie_views/test-a": 1, "movie_views/test-b": 1,
		"retention_d0/": 1, "retention_d1/": 0.5, "retention_d7/": 1,
	}
	for day := 2; day <= 6; day++ {
		want[fmt.Sprintf("retention_d%d/", day)] = 0
	}
	for run := 0; run < 2; run++ {
		aggregateDate(t, client, "2000-01-01")
		rows := readMetrics(t, client, "2000-01-01")
		if len(rows) != len(want) {
			t.Fatalf("run %d: got %d rows, want %d", run, len(rows), len(want))
		}
		for _, row := range rows {
			key := row.Metric + "/" + row.Dimension
			value, ok := want[key]
			if !ok || row.Value == nil || math.Abs(*row.Value-value) > 1e-9 {
				t.Fatalf("run %d: unexpected metric %+v, want %v", run, row, value)
			}
			if _, err := time.Parse(time.RFC3339Nano, row.ComputedAt); err != nil {
				t.Fatalf("invalid computed_at %q", row.ComputedAt)
			}
		}
		ch := clickhouseRequest(t, client, `SELECT metric, dimension, value FROM cinema.daily_metrics
			WHERE date = '2000-01-01' ORDER BY metric, dimension FORMAT JSONEachRow`, nil)
		decoder := json.NewDecoder(bytes.NewReader(ch))
		count := 0
		for {
			var row metricRow
			if err := decoder.Decode(&row); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			value, ok := want[row.Metric+"/"+row.Dimension]
			if !ok || row.Value == nil || math.Abs(*row.Value-value) > 1e-9 {
				t.Fatalf("unexpected ClickHouse metric: %+v", row)
			}
			count++
		}
		if count != len(want) {
			t.Fatalf("ClickHouse has %d rows, want %d", count, len(want))
		}
	}
	aggregateDate(t, client, "2000-01-20")
	for _, row := range readMetrics(t, client, "2000-01-20") {
		if row.Metric == "view_conversion" || row.Metric == "avg_watch_seconds" || strings.HasPrefix(row.Metric, "retention_") {
			if row.Value != nil {
				t.Fatalf("empty day must have NULL for %s", row.Metric)
			}
		}
	}
	today := time.Now().UTC().Format(time.DateOnly)
	aggregateDate(t, client, today)
	for _, row := range readMetrics(t, client, today) {
		if (row.Metric == "retention_d1" || row.Metric == "retention_d7") && row.Value != nil {
			t.Fatalf("immature retention must be NULL: %+v", row)
		}
	}
}

func aggregateDate(t *testing.T, client *http.Client, date string) {
	t.Helper()
	endpoint := env("AGGREGATION_URL", "http://localhost:8082") + "/aggregate?date=" + date
	for attempt := 0; attempt < 30; attempt++ {
		resp, err := client.Post(endpoint, "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode == http.StatusConflict {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("aggregate %s: HTTP %d: %s", date, resp.StatusCode, body)
		}
		return
	}
	t.Fatal("aggregation remained busy")
}

func readMetrics(t *testing.T, client *http.Client, date string) []metricRow {
	t.Helper()
	resp, err := client.Get(env("AGGREGATION_URL", "http://localhost:8082") + "/metrics?date=" + date)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics: HTTP %d", resp.StatusCode)
	}
	var rows []metricRow
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func clickhouseRequest(t *testing.T, client *http.Client, query string, body []byte) []byte {
	t.Helper()
	params := url.Values{"query": {query}, "wait_end_of_query": {"1"}}
	req, err := http.NewRequest(http.MethodPost, env("CLICKHOUSE_URL", "http://localhost:8123")+"/?"+params.Encode(), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth(env("CLICKHOUSE_USER", "movie"), env("CLICKHOUSE_PASSWORD", "movie"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatal("ClickHouse HTTP " + strconv.Itoa(resp.StatusCode) + ": " + string(data))
	}
	return data
}
