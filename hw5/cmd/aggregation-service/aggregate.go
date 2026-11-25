package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed queries/*.sql
var queries embed.FS

var errBusy = errors.New("aggregation is already running")

type service struct {
	pg         *pgxpool.Pool
	http       *http.Client
	chURL      string
	chUser     string
	chPassword string
	mu         sync.Mutex
}

type result struct {
	Date    string `json:"date"`
	Events  int    `json:"events"`
	Metrics int    `json:"metrics"`
}

func (s *service) recalculate(ctx context.Context, date string) ([]result, error) {
	if !s.mu.TryLock() {
		return nil, errBusy
	}
	defer s.mu.Unlock()
	started := time.Now()
	log.Printf("aggregation started date=%s", date)
	var cycleErr error
	processed := 0
	defer func() {
		log.Printf("aggregation finished date=%s events=%d duration=%s error=%v", date, processed, time.Since(started), cycleErr)
	}()
	asOf := time.Now().UTC().Format(time.DateOnly)
	dates := []string{date}
	if date == "" {
		body, err := s.clickhouse(ctx, `SELECT DISTINCT toDate(timestamp) AS date
			FROM cinema.events WHERE toDate(timestamp) <= {as_of:Date} ORDER BY date FORMAT TabSeparated`,
			map[string]string{"as_of": asOf}, nil)
		if err != nil {
			cycleErr = err
			return nil, err
		}
		dates = strings.Fields(string(body))
		if len(dates) == 0 {
			dates = []string{asOf}
		}
	}
	results := make([]result, 0, len(dates))
	for _, day := range dates {
		item, err := s.calculateDate(ctx, day, asOf)
		if err != nil {
			cycleErr = fmt.Errorf("date %s: %w", day, err)
			return results, cycleErr
		}
		processed += item.Events
		results = append(results, item)
	}
	return results, nil
}

func (s *service) calculateDate(ctx context.Context, date, asOf string) (result, error) {
	computedAt := time.Now().UTC().Truncate(time.Microsecond)
	rows := make([]metric, 0)
	params := map[string]string{"date": date, "as_of": asOf}
	output := result{Date: date}
	for _, name := range []string{"daily", "movies", "retention"} {
		query, err := queries.ReadFile("queries/" + name + ".sql")
		if err != nil {
			return output, err
		}
		data, err := s.clickhouse(ctx, string(query), params, nil)
		if err != nil {
			return output, err
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		for {
			var row metric
			if err := decoder.Decode(&row); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				return output, err
			}
			row.Date = date
			row.ComputedAt = computedAt.Format("2006-01-02 15:04:05.000000")
			rows = append(rows, row)
			if row.Metric == "events" && row.Value != nil {
				output.Events = int(*row.Value)
			}
		}
	}
	if err := s.saveClickHouse(ctx, date, rows); err != nil {
		return output, err
	}
	if err := s.savePostgres(ctx, date, computedAt, rows); err != nil {
		return output, err
	}
	output.Metrics = len(rows)
	return output, nil
}

func (s *service) schedule(ctx context.Context, interval time.Duration) {
	for {
		cycleCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		_, err := s.recalculate(cycleCtx, "")
		cancel()
		if err != nil {
			log.Printf("scheduled aggregation: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}
