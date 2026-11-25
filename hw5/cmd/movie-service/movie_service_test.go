package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	moviev1 "hw5/gen/movie/v1"
)

const validJSON = `{
	"event_id":"a6478a58-d06a-46c4-9ee4-21802c93b741",
	"user_id":"user-1", "movie_id":"movie-1",
	"event_type":"VIEW_STARTED", "device_type":"DESKTOP",
	"timestamp":"2026-11-23T12:00:00Z", "session_id":"session-1",
	"progress_seconds":0
}`

func TestEventValidation(t *testing.T) {
	valid := new(moviev1.MovieEvent)
	if err := protojson.Unmarshal([]byte(validJSON), valid); err != nil {
		t.Fatal(err)
	}
	if err := validateEvent(valid); err != nil {
		t.Fatalf("zero progress must be valid for VIEW_STARTED: %v", err)
	}
	cases := map[string]func(*moviev1.MovieEvent){
		"invalid UUID":      func(e *moviev1.MovieEvent) { e.EventId = "not-a-uuid" },
		"empty user":        func(e *moviev1.MovieEvent) { e.UserId = " " },
		"empty session":     func(e *moviev1.MovieEvent) { e.SessionId = "" },
		"empty movie":       func(e *moviev1.MovieEvent) { e.MovieId = "" },
		"missing timestamp": func(e *moviev1.MovieEvent) { e.Timestamp = nil },
		"invalid timestamp": func(e *moviev1.MovieEvent) { e.Timestamp.Nanos = -1 },
		"missing type":      func(e *moviev1.MovieEvent) { e.EventType = 0 },
		"unknown type":      func(e *moviev1.MovieEvent) { e.EventType = 99 },
		"missing device":    func(e *moviev1.MovieEvent) { e.DeviceType = 0 },
		"unknown device":    func(e *moviev1.MovieEvent) { e.DeviceType = 99 },
		"missing progress":  func(e *moviev1.MovieEvent) { e.ProgressSeconds = nil },
		"negative progress": func(e *moviev1.MovieEvent) { e.ProgressSeconds = proto.Int32(-1) },
		"like with progress": func(e *moviev1.MovieEvent) {
			e.EventType = moviev1.MovieEvent_LIKED
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			event := proto.Clone(valid).(*moviev1.MovieEvent)
			change(event)
			if err := validateEvent(event); err == nil {
				t.Fatal("invalid event accepted")
			}
		})
	}
	search := proto.Clone(valid).(*moviev1.MovieEvent)
	search.EventType, search.MovieId, search.ProgressSeconds = moviev1.MovieEvent_SEARCHED, "", nil
	if err := validateEvent(search); err != nil {
		t.Fatalf("search without a movie or progress must be valid: %v", err)
	}
}

func TestEventsAPI(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name       string
		body       string
		publishErr error
		wantStatus int
		wantCalls  int
	}{
		{"success", validJSON, nil, http.StatusCreated, 1},
		{"Kafka failure", validJSON, errors.New("broker unavailable"), http.StatusServiceUnavailable, 1},
		{"bad JSON", `{`, nil, http.StatusBadRequest, 0},
		{"empty event", `{}`, nil, http.StatusBadRequest, 0},
		{"unknown field", strings.Replace(validJSON, `"progress_seconds":0`, `"progress_seconds":0,"extra":true`, 1), nil, http.StatusBadRequest, 0},
		{"missing progress", strings.Replace(validJSON, `"progress_seconds":0`, `"progress_seconds":null`, 1), nil, http.StatusBadRequest, 0},
		{"unknown enum", strings.Replace(validJSON, `"VIEW_STARTED"`, `"OTHER"`, 1), nil, http.StatusBadRequest, 0},
		{"invalid date", strings.Replace(validJSON, `2026-11-23T12:00:00Z`, `yesterday`, 1), nil, http.StatusBadRequest, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			router := newRouter(func(ctx context.Context, event *moviev1.MovieEvent) error {
				calls++
				if event.UserId != "user-1" || event.EventId != "a6478a58-d06a-46c4-9ee4-21802c93b741" {
					t.Fatal("event changed before publication")
				}
				return tc.publishErr
			}, func(context.Context) error { return nil })
			recorder := httptest.NewRecorder()
			router.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(tc.body)))
			if recorder.Code != tc.wantStatus || calls != tc.wantCalls {
				t.Fatalf("status=%d calls=%d body=%s", recorder.Code, calls, recorder.Body)
			}
			if tc.wantStatus == http.StatusCreated {
				var response map[string]string
				if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
					t.Fatal(err)
				}
				if response["event_id"] != "a6478a58-d06a-46c4-9ee4-21802c93b741" {
					t.Fatalf("unexpected response: %v", response)
				}
			}
		})
	}
}

func TestGeneratorSessions(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	seen := map[string]bool{}
	types := map[moviev1.MovieEvent_EventType]bool{}
	finished := 0
	for number := 0; number < 60; number++ {
		events := makeSession(number, now)
		started, paused := false, false
		var progress int32
		var previous time.Time
		for _, event := range events {
			if err := validateEvent(event); err != nil {
				t.Fatalf("session %d: %v", number, err)
			}
			if seen[event.EventId] {
				t.Fatal("duplicate event_id")
			}
			seen[event.EventId] = true
			types[event.EventType] = true
			if event.UserId != events[0].UserId || event.SessionId != events[0].SessionId {
				t.Fatal("user or session changed within a session")
			}
			timestamp := event.Timestamp.AsTime()
			if timestamp.After(now) || !timestamp.After(previous) {
				t.Fatal("timestamps must increase and not be in the future")
			}
			previous = timestamp
			if event.ProgressSeconds != nil {
				if *event.ProgressSeconds < progress {
					t.Fatal("progress went backwards")
				}
				progress = *event.ProgressSeconds
			}
			switch event.EventType {
			case moviev1.MovieEvent_VIEW_STARTED:
				started = true
			case moviev1.MovieEvent_VIEW_PAUSED:
				if !started {
					t.Fatal("pause without start")
				}
				paused = true
			case moviev1.MovieEvent_VIEW_RESUMED:
				if !paused {
					t.Fatal("resume without pause")
				}
				paused = false
			case moviev1.MovieEvent_VIEW_FINISHED:
				if !started || paused {
					t.Fatal("finish without an active view")
				}
				finished++
			}
		}
	}
	if len(types) != 6 || finished == 0 || finished == 60 {
		t.Fatalf("expected all event types and both completed and abandoned sessions: types=%d finished=%d", len(types), finished)
	}
}
