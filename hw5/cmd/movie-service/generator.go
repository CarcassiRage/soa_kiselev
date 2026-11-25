package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	moviev1 "hw5/gen/movie/v1"
)

func generate(ctx context.Context, interval time.Duration, publish publishFunc) {
	for session := 0; ; session++ {
		for _, event := range makeSession(session, time.Now().UTC()) {
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}
			if err := publish(ctx, event); err != nil {
				log.Printf("generator abandoned session_id=%s error=%v", event.SessionId, err)
				break
			}
		}
	}
}

func makeSession(number int, now time.Time) []*moviev1.MovieEvent {
	sessionID := uuid.NewString()
	start := now.Add(-4 * time.Minute)
	event := func(kind moviev1.MovieEvent_EventType, seconds int, progress *int32) *moviev1.MovieEvent {
		return &moviev1.MovieEvent{
			EventId: uuid.NewString(), UserId: fmt.Sprintf("user-%02d", number%20+1),
			MovieId: fmt.Sprintf("movie-%02d", number%7+1), SessionId: sessionID,
			EventType: kind, DeviceType: moviev1.MovieEvent_DeviceType(number%4 + 1),
			Timestamp:       timestamppb.New(start.Add(time.Duration(seconds) * time.Second)),
			ProgressSeconds: progress,
		}
	}
	search := event(moviev1.MovieEvent_SEARCHED, 0, nil)
	search.MovieId = ""
	events := []*moviev1.MovieEvent{
		search,
		event(moviev1.MovieEvent_VIEW_STARTED, 5, proto.Int32(0)),
		event(moviev1.MovieEvent_VIEW_PAUSED, 65, proto.Int32(60)),
	}
	if number%3 == 0 {
		return events
	}
	events = append(events,
		event(moviev1.MovieEvent_VIEW_RESUMED, 80, proto.Int32(60)),
		event(moviev1.MovieEvent_VIEW_FINISHED, 185, proto.Int32(165)),
	)
	if number%2 == 0 {
		events = append(events, event(moviev1.MovieEvent_LIKED, 190, nil))
	}
	return events
}
