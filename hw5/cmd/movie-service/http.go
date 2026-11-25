package main

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/protobuf/encoding/protojson"
	moviev1 "hw5/gen/movie/v1"
)

type publishFunc func(context.Context, *moviev1.MovieEvent) error

func newRouter(publish publishFunc, ping func(context.Context) error) *gin.Engine {
	router := gin.Default()
	router.GET("/health", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		if err := ping(ctx); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Kafka is unavailable"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	router.POST("/events", func(c *gin.Context) {
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10))
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "cannot read event (maximum 64 KiB)"})
			return
		}
		event := new(moviev1.MovieEvent)
		if err := protojson.Unmarshal(body, event); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if err := validateEvent(event); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
		defer cancel()
		if err := publish(ctx, event); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "could not confirm publication to Kafka"})
			return
		}
		c.JSON(http.StatusCreated, gin.H{"event_id": event.EventId})
	})
	return router
}
