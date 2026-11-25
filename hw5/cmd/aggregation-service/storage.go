package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type metric struct {
	Date       string   `json:"date"`
	Metric     string   `json:"metric"`
	Dimension  string   `json:"dimension"`
	Value      *float64 `json:"value"`
	ComputedAt string   `json:"computed_at"`
}

func (s *service) clickhouse(ctx context.Context, query string, params map[string]string, data []byte) ([]byte, error) {
	values := url.Values{"wait_end_of_query": {"1"}}
	for key, value := range params {
		values.Set("param_"+key, value)
	}
	if data == nil {
		data = []byte(query)
	} else {
		values.Set("query", query)
	}
	endpoint := strings.TrimRight(s.chURL, "/") + "/?" + values.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(s.chUser, s.chPassword)
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ClickHouse HTTP %d: %s", resp.StatusCode, body)
	}
	return body, nil
}

func (s *service) saveClickHouse(ctx context.Context, date string, rows []metric) error {
	if _, err := s.clickhouse(ctx, "TRUNCATE TABLE cinema.daily_metrics_stage", nil, nil); err != nil {
		return err
	}
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	for _, row := range rows {
		if err := encoder.Encode(row); err != nil {
			return err
		}
	}
	if _, err := s.clickhouse(ctx, "INSERT INTO cinema.daily_metrics_stage FORMAT JSONEachRow", nil, data.Bytes()); err != nil {
		return err
	}
	_, err := s.clickhouse(ctx,
		"ALTER TABLE cinema.daily_metrics REPLACE PARTITION {partition:UInt32} FROM cinema.daily_metrics_stage",
		map[string]string{"partition": strings.ReplaceAll(date, "-", "")}, nil)
	return err
}

func (s *service) savePostgres(ctx context.Context, date string, computedAt time.Time, rows []metric) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if err = s.replacePostgres(ctx, date, computedAt, rows); err == nil {
			return nil
		}
		log.Printf("postgres write date=%s attempt=%d error=%v", date, attempt+1, err)
		if attempt == 2 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond * time.Duration(1<<attempt)):
		}
	}
	return err
}

func (s *service) replacePostgres(ctx context.Context, date string, computedAt time.Time, rows []metric) error {
	tx, err := s.pg.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	day, err := time.Parse(time.DateOnly, date)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM daily_metrics WHERE date = $1", day); err != nil {
		return err
	}
	values := make([][]any, 0, len(rows))
	for _, row := range rows {
		values = append(values, []any{day, row.Metric, row.Dimension, row.Value, computedAt})
	}
	_, err = tx.CopyFrom(ctx, pgx.Identifier{"daily_metrics"},
		[]string{"date", "metric", "dimension", "value", "computed_at"}, pgx.CopyFromRows(values))
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *service) readMetrics(ctx context.Context, date string) ([]metric, error) {
	day, _ := time.Parse(time.DateOnly, date)
	rows, err := s.pg.Query(ctx, `SELECT date, metric, dimension, value, computed_at
		FROM daily_metrics WHERE date = $1 ORDER BY metric, value DESC NULLS LAST, dimension`, day)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]metric, 0)
	for rows.Next() {
		var row metric
		var dateValue, computedAt time.Time
		if err := rows.Scan(&dateValue, &row.Metric, &row.Dimension, &row.Value, &computedAt); err != nil {
			return nil, err
		}
		row.Date = dateValue.Format(time.DateOnly)
		row.ComputedAt = computedAt.UTC().Format(time.RFC3339Nano)
		result = append(result, row)
	}
	return result, rows.Err()
}
