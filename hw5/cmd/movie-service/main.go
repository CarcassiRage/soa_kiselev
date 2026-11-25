package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	enabled, err := strconv.ParseBool(env("GENERATOR_ENABLED", "false"))
	if err != nil {
		return fmt.Errorf("GENERATOR_ENABLED: %w", err)
	}
	interval, err := time.ParseDuration(env("GENERATOR_INTERVAL", "1s"))
	if err != nil || interval <= 0 {
		return fmt.Errorf("GENERATOR_INTERVAL must be a positive duration, for example 1s")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	info, err := lookupSchema(ctx, env("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
	if err != nil {
		return err
	}
	log.Printf("schema subject=%s id=%d version=%d", schemaSubject, info.ID, info.Version)
	client, err := newKafkaClient(env("KAFKA_BROKERS", "localhost:9092"))
	if err != nil {
		return err
	}
	p := &publisher{client: client, schema: info}
	server := &http.Server{
		Addr: env("HTTP_ADDR", ":8080"), Handler: newRouter(p.publish, client.Ping),
		ReadHeaderTimeout: 5 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.ListenAndServe() }()
	generatorDone := make(chan struct{})
	go func() {
		defer close(generatorDone)
		if enabled {
			log.Printf("generator enabled interval=%s", interval)
			generate(ctx, interval, p.publish)
		}
	}()

	select {
	case <-ctx.Done():
	case err = <-serverErrors:
	}
	stop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
		log.Printf("HTTP shutdown: %v", shutdownErr)
	}
	client.Close()
	<-generatorDone
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
