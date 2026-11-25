package main

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
	moviev1 "hw5/gen/movie/v1"
)

func validateEvent(event *moviev1.MovieEvent) error {
	if _, err := uuid.Parse(event.EventId); err != nil || len(event.EventId) != 36 {
		return fmt.Errorf("event_id must be a UUID in xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx format")
	}
	if strings.TrimSpace(event.UserId) == "" || strings.TrimSpace(event.SessionId) == "" {
		return fmt.Errorf("user_id and session_id are required")
	}
	if event.EventType < moviev1.MovieEvent_VIEW_STARTED || event.EventType > moviev1.MovieEvent_SEARCHED {
		return fmt.Errorf("event_type must be one of VIEW_STARTED, VIEW_FINISHED, VIEW_PAUSED, VIEW_RESUMED, LIKED, SEARCHED")
	}
	if event.DeviceType < moviev1.MovieEvent_MOBILE || event.DeviceType > moviev1.MovieEvent_TABLET {
		return fmt.Errorf("device_type must be one of MOBILE, DESKTOP, TV, TABLET")
	}
	if err := event.Timestamp.CheckValid(); err != nil {
		return fmt.Errorf("timestamp must be a valid RFC3339 timestamp")
	}
	if event.EventType != moviev1.MovieEvent_SEARCHED && strings.TrimSpace(event.MovieId) == "" {
		return fmt.Errorf("movie_id is required except for SEARCHED")
	}
	view := event.EventType >= moviev1.MovieEvent_VIEW_STARTED && event.EventType <= moviev1.MovieEvent_VIEW_RESUMED
	if view && (event.ProgressSeconds == nil || *event.ProgressSeconds < 0) {
		return fmt.Errorf("progress_seconds must be present and nonnegative for VIEW_* events")
	}
	if !view && event.ProgressSeconds != nil {
		return fmt.Errorf("progress_seconds must be absent for LIKED and SEARCHED")
	}
	return nil
}
