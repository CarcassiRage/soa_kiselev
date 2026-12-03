package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/gocql/gocql"
)

type changeSet struct {
	Status    string
	WriteTime int64
	Stocks    []stock
	Totals    []total
	Order     *order
}

func (db store) prepare(ctx context.Context, e event, at time.Time) (changeSet, error) {
	p := changeSet{Status: "APPLIED", WriteTime: time.Now().UnixMicro()}
	moves, o, err := db.movements(ctx, e, at)
	if err != nil {
		return p, err
	}
	p.Order = o
	if o != nil {
		p.WriteTime = max(p.WriteTime, o.writeTime+1)
	}

	before := make(map[stockKey]stock)
	after := make(map[stockKey]stock)
	for _, m := range moves {
		if strings.TrimSpace(m.key.ProductID) == "" || strings.TrimSpace(m.key.ZoneID) == "" {
			return p, invalid("product_id and zone_id are required for every stock movement")
		}
		if _, ok := before[m.key]; ok {
			continue
		}
		s, err := db.stock(ctx, m.key)
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			return p, err
		}
		if err == nil && !at.After(s.LastEventAt) {
			return p, errStale
		}
		before[m.key], after[m.key] = s, s
		p.WriteTime = max(p.WriteTime, s.writeTime+1)
	}
	for _, m := range moves {
		s := after[m.key]
		s.Available += m.available
		s.Reserved += m.reserved
		s.OrderReserved += m.orderReserved
		if m.count != nil {
			s.Available = int64(*m.count)
		}
		if s.Available < 0 {
			return p, invalid("not enough available stock for %s in %s", s.ProductID, s.ZoneID)
		}
		if s.OrderReserved < 0 || s.Reserved < s.OrderReserved {
			return p, invalid("not enough reserved stock for %s in %s", s.ProductID, s.ZoneID)
		}
		if e.Type == received {
			s.SupplierID = e.SupplierID
		}
		s.LastEventAt = at
		after[m.key] = s
	}

	productDeltas := make(map[string]total)
	zoneDeltas := make(map[string]int64)
	for key, s := range after {
		p.Stocks = append(p.Stocks, s)
		available := s.Available - before[key].Available
		reserved := s.Reserved - before[key].Reserved
		delta := productDeltas[key.ProductID]
		delta.Available += available
		delta.Reserved += reserved
		productDeltas[key.ProductID] = delta
		zoneDeltas[key.ZoneID] += available + reserved
	}
	for zone, added := range zoneDeltas {
		if added > 0 {
			if err := db.checkCapacity(ctx, zone, added); err != nil {
				return p, err
			}
		}
	}
	for id, delta := range productDeltas {
		t, err := db.total(ctx, id)
		if err != nil && !errors.Is(err, gocql.ErrNotFound) {
			return p, err
		}
		t.Available += delta.Available
		t.Reserved += delta.Reserved
		p.Totals = append(p.Totals, t)
		p.WriteTime = max(p.WriteTime, t.writeTime+1)
	}
	return p, nil
}

func (db store) apply(ctx context.Context, e event, version int, partition int32, offset int64) (string, error) {
	if strings.TrimSpace(e.ID) == "" {
		return "", invalid("event_id is required")
	}
	replay := func() (string, error) {
		var firstOffset int64
		var data []byte
		err := db.Query("SELECT kafka_offset, changes FROM processed_events WHERE event_id = ?", e.ID).
			WithContext(ctx).Scan(&firstOffset, &data)
		if err != nil {
			return "", err
		}
		if firstOffset != offset {
			return "DUPLICATE", nil
		}
		var p changeSet
		if err := json.Unmarshal(data, &p); err != nil {
			return "", err
		}
		return p.Status, db.write(ctx, e.ID, p)
	}
	status, err := replay()
	if !errors.Is(err, gocql.ErrNotFound) {
		return status, err
	}
	at, err := time.Parse(time.RFC3339Nano, e.Timestamp)
	if err != nil {
		return "", invalid("invalid timestamp %q", e.Timestamp)
	}
	at = at.UTC().Truncate(time.Millisecond)
	p, err := db.prepare(ctx, e, at)
	if errors.Is(err, errStale) {
		p = changeSet{Status: "IGNORED", WriteTime: time.Now().UnixMicro()}
	} else if err != nil {
		return "", err
	}
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	ok, err := db.Query(`INSERT INTO processed_events
		(event_id, event_type, event_time, kafka_partition, kafka_offset, schema_version, supplier_id, changes)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, e.ID, e.Type, at, partition, offset, version, e.SupplierID, data).
		WithContext(ctx).MapScanCAS(map[string]any{})
	if err != nil {
		return "", err
	}
	if !ok {
		return replay()
	}
	return p.Status, db.write(ctx, e.ID, p)
}

func (db store) write(ctx context.Context, id string, p changeSet) error {
	b := db.NewBatch(gocql.LoggedBatch).WithContext(ctx).WithTimestamp(p.WriteTime)
	b.SetConsistency(gocql.Quorum)
	for _, s := range p.Stocks {
		b.Query(`INSERT INTO inventory_by_product_zone
			(product_id, zone_id, available_quantity, reserved_quantity, order_reserved_quantity, last_event_at, supplier_id)
			VALUES (?, ?, ?, ?, ?, ?, ?)`, s.ProductID, s.ZoneID, s.Available, s.Reserved, s.OrderReserved, s.LastEventAt, s.SupplierID)
		b.Query(`INSERT INTO inventory_by_zone (zone_id, product_id, available_quantity, reserved_quantity)
			VALUES (?, ?, ?, ?)`, s.ZoneID, s.ProductID, s.Available, s.Reserved)
	}
	for _, t := range p.Totals {
		b.Query(`INSERT INTO inventory_by_product (product_id, total_available, total_reserved)
			VALUES (?, ?, ?)`, t.ProductID, t.Available, t.Reserved)
	}
	if o := p.Order; o != nil {
		b.Query(`INSERT INTO orders_by_id (order_id, status, items, last_event_at)
			VALUES (?, ?, ?, ?)`, o.ID, o.Status, o.Items, o.LastEventAt)
	}
	const setStatus = "UPDATE processed_events SET status = ? WHERE event_id = ?"
	b.Query(setStatus, p.Status, id)
	err := db.ExecuteBatch(b)
	if invalidRequest(err) {
		if markErr := db.Query(setStatus, "REJECTED", id).WithContext(ctx).WithTimestamp(p.WriteTime).Exec(); markErr != nil {
			return markErr
		}
	}
	return err
}

func invalidRequest(err error) bool {
	var request gocql.RequestError
	return errors.As(err, &request) && request.Code() == gocql.ErrCodeInvalid
}
