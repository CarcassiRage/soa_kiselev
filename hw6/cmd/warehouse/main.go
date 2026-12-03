package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gocql/gocql"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	eventsTopic = "warehouse-events"
	dlqTopic    = "warehouse-events-dlq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	if len(os.Args) != 2 {
		return errors.New("usage: warehouse register|wms|consumer")
	}
	mode := os.Args[1]
	registry := schemaRegistry{url: os.Getenv("SCHEMA_REGISTRY_URL"), client: &http.Client{Timeout: 10 * time.Second}}
	if mode == "register" {
		return registry.register(ctx)
	}
	if mode != "wms" && mode != "consumer" {
		return fmt.Errorf("unknown command %q", mode)
	}
	schemas, err := registry.load(ctx)
	if err != nil {
		return err
	}

	cluster := gocql.NewCluster(strings.Split(os.Getenv("CASSANDRA_HOSTS"), ",")...)
	cluster.Keyspace = "warehouse"
	cluster.Consistency = gocql.Quorum
	cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.DCAwareRoundRobinPolicy("dc1"))
	session, err := cluster.CreateSession()
	if err != nil {
		return err
	}
	defer session.Close()
	db := store{session}

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(os.Getenv("KAFKA_BROKERS"), ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(15 * time.Second),
		kgo.ProduceRequestTimeout(10 * time.Second),
		kgo.ProducerBatchMaxBytes(10 << 20),
	}
	if mode == "consumer" {
		opts = append(opts, kgo.ConsumerGroup("warehouse-state-consumer"), kgo.ConsumeTopics(eventsTopic),
			kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	}
	kafka, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer kafka.CloseAllowingRebalance()
	if mode == "consumer" {
		return consume(ctx, kafka, db, schemas)
	}

	api := api{db: db, kafka: kafka, schemas: schemas}
	server := http.Server{Addr: ":8080", Handler: api.routes(), ReadHeaderTimeout: 5 * time.Second}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(stopCtx)
	}()
	log.Print("WMS listening on :8080")
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-stopped
	return nil
}
