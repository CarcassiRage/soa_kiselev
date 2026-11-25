package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestParseDate(t *testing.T) {
	now := time.Date(2026, 11, 25, 1, 0, 0, 0, time.FixedZone("MSK", 3*60*60))
	for _, value := range []string{"2026-11-24", "2000-02-29", "1970-01-01"} {
		if got, err := parseDate(value, now); err != nil || got != value {
			t.Fatalf("date %q: got %q, error %v", value, got, err)
		}
	}
	for _, value := range []string{"", "2026-11-25", "2026-02-29", "2026-1-01", "1969-12-31", "2026-11-24T00:00:00Z"} {
		if _, err := parseDate(value, now); err == nil {
			t.Fatalf("accepted invalid date %q", value)
		}
	}
}

func TestInvalidDateDoesNotAccessStorage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	s := &service{}
	router := s.router()
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		path := "/aggregate"
		if method == http.MethodGet {
			path = "/metrics"
		}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(method, path+"?date=not-a-date", nil))
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("%s: got %d: %s", path, recorder.Code, recorder.Body)
		}
	}
}
