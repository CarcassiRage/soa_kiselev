package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

const (
	received  = "PRODUCT_RECEIVED"
	shipped   = "PRODUCT_SHIPPED"
	moved     = "PRODUCT_MOVED"
	reserved  = "PRODUCT_RESERVED"
	released  = "PRODUCT_RELEASED"
	counted   = "INVENTORY_COUNTED"
	created   = "ORDER_CREATED"
	completed = "ORDER_COMPLETED"
)

type item struct {
	ProductID string `json:"product_id" avro:"product_id" cql:"product_id"`
	ZoneID    string `json:"zone_id" avro:"zone_id" cql:"zone_id"`
	Quantity  int32  `json:"quantity" avro:"quantity" cql:"quantity"`
}

type event struct {
	ID              string  `json:"event_id" avro:"event_id"`
	Type            string  `json:"event_type" avro:"event_type"`
	Timestamp       string  `json:"timestamp" avro:"timestamp"`
	ProductID       string  `json:"product_id,omitempty" avro:"product_id"`
	ZoneID          string  `json:"zone_id,omitempty" avro:"zone_id"`
	FromZoneID      string  `json:"from_zone_id,omitempty" avro:"from_zone_id"`
	ToZoneID        string  `json:"to_zone_id,omitempty" avro:"to_zone_id"`
	Quantity        int32   `json:"quantity" avro:"quantity"`
	CountedQuantity *int32  `json:"counted_quantity,omitempty" avro:"counted_quantity"`
	OrderID         string  `json:"order_id,omitempty" avro:"order_id"`
	Items           []item  `json:"items,omitempty" avro:"items"`
	SupplierID      *string `json:"supplier_id,omitempty" avro:"supplier_id"`
}

type invalidEvent struct{ reason string }

func (e *invalidEvent) Error() string { return e.reason }

func invalid(format string, args ...any) error {
	return &invalidEvent{fmt.Sprintf(format, args...)}
}

var errStale = errors.New("stale event")

type stockKey struct {
	ProductID string `json:"product_id"`
	ZoneID    string `json:"zone_id"`
}

type movement struct {
	key           stockKey
	available     int64
	reserved      int64
	orderReserved int64
	count         *int32
}

func (db store) movements(ctx context.Context, e event, at time.Time) ([]movement, *order, error) {
	if e.Type == created || e.Type == completed {
		return db.orderMovements(ctx, e, at)
	}
	m := movement{key: stockKey{e.ProductID, e.ZoneID}}
	qty := int64(e.Quantity)
	switch e.Type {
	case counted:
		if e.CountedQuantity == nil || *e.CountedQuantity < 0 {
			return nil, nil, invalid("counted_quantity must be zero or greater")
		}
		m.count = e.CountedQuantity
	case received, shipped, reserved, released, moved:
		if qty <= 0 {
			return nil, nil, invalid("quantity must be positive, got %d", qty)
		}
		switch e.Type {
		case received:
			m.available = qty
		case shipped:
			m.available = -qty
		case reserved:
			m.available, m.reserved = -qty, qty
		case released:
			m.available, m.reserved = qty, -qty
		case moved:
			if e.FromZoneID == e.ToZoneID {
				return nil, nil, invalid("source and destination zones must differ")
			}
			return []movement{
				{key: stockKey{e.ProductID, e.FromZoneID}, available: -qty},
				{key: stockKey{e.ProductID, e.ToZoneID}, available: qty},
			}, nil, nil
		}
	default:
		return nil, nil, invalid("unknown event_type %q", e.Type)
	}
	return []movement{m}, nil, nil
}

func (db store) orderMovements(ctx context.Context, e event, at time.Time) ([]movement, *order, error) {
	if strings.TrimSpace(e.OrderID) == "" {
		return nil, nil, invalid("order_id is required")
	}
	o, err := db.order(ctx, e.OrderID)
	if err != nil && !errors.Is(err, gocql.ErrNotFound) {
		return nil, nil, err
	}
	exists := err == nil
	if exists && !at.After(o.LastEventAt) {
		return nil, nil, errStale
	}
	if e.Type == created {
		if exists {
			return nil, nil, invalid("order %s already exists", e.OrderID)
		}
		if len(e.Items) == 0 {
			return nil, nil, invalid("order must contain at least one item")
		}
		o = order{ID: e.OrderID, Status: "CREATED", Items: e.Items}
	} else {
		if !exists || o.Status != "CREATED" {
			return nil, nil, invalid("order %s is missing or already completed", e.OrderID)
		}
		o.Status = "COMPLETED"
	}
	o.LastEventAt = at
	moves := make([]movement, 0, len(o.Items))
	for _, line := range o.Items {
		if line.Quantity <= 0 {
			return nil, nil, invalid("quantity must be positive for %s", line.ProductID)
		}
		qty := int64(line.Quantity)
		m := movement{key: stockKey{line.ProductID, line.ZoneID}}
		if e.Type == created {
			m.available, m.reserved, m.orderReserved = -qty, qty, qty
		} else {
			m.reserved, m.orderReserved = -qty, -qty
		}
		moves = append(moves, m)
	}
	return moves, &o, nil
}
