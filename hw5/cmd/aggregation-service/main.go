package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	interval, err := time.ParseDuration(env("AGGREGATION_INTERVAL", "60s"))
	if err != nil || interval <= 0 {
		return fmt.Errorf("AGGREGATION_INTERVAL must be a positive duration")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, env("DATABASE_URL", "postgres://movie:movie@localhost:55432/analytics?sslmode=disable"))
	if err != nil {
		return err
	}
	defer pool.Close()
	s := &service{
		pg: pool, http: &http.Client{Timeout: 60 * time.Second},
		chURL:  env("CLICKHOUSE_URL", "http://localhost:8123"),
		chUser: env("CLICKHOUSE_USER", "movie"), chPassword: env("CLICKHOUSE_PASSWORD", "movie"),
	}
	server := &http.Server{Addr: env("HTTP_ADDR", ":8082"), Handler: s.router(), ReadHeaderTimeout: 5 * time.Second}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.ListenAndServe() }()
	schedulerDone := make(chan struct{})
	go func() { defer close(schedulerDone); s.schedule(ctx, interval) }()
	select {
	case <-ctx.Done():
	case err = <-serverErrors:
	}
	stop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
		log.Printf("HTTP shutdown: %v", shutdownErr)
		server.Close()
	}
	<-schedulerDone
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *service) router() *gin.Engine {
	r := gin.Default()
	r.GET("/health", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer cancel()
		_, err := s.clickhouse(ctx, "SELECT count() FROM cinema.daily_metrics", nil, nil)
		if err != nil || s.pg.Ping(ctx) != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "storage is unavailable"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.POST("/aggregate", func(c *gin.Context) {
		date, err := parseDate(c.Query("date"), time.Now())
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Minute)
		defer cancel()
		rows, err := s.recalculate(ctx, date)
		if errors.Is(err, errBusy) {
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		} else if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "aggregation failed"})
		} else {
			c.JSON(http.StatusOK, rows[0])
		}
	})
	r.GET("/metrics", func(c *gin.Context) {
		date, err := parseDate(c.Query("date"), time.Now())
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		rows, err := s.readMetrics(c.Request.Context(), date)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "could not read metrics"})
			return
		}
		c.JSON(http.StatusOK, rows)
	})
	return r
}

func parseDate(value string, now time.Time) (string, error) {
	date, err := time.Parse(time.DateOnly, value)
	if err != nil || date.Format(time.DateOnly) != value {
		return "", fmt.Errorf("date must have YYYY-MM-DD format")
	}
	if value > now.UTC().Format(time.DateOnly) || value < "1970-01-01" {
		return "", fmt.Errorf("date must be between 1970-01-01 and today (UTC)")
	}
	return value, nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
