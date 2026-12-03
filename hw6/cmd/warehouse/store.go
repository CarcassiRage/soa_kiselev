package main

import (
	"context"
	"errors"
	"time"

	"github.com/gocql/gocql"
)

type store struct{ *gocql.Session }

type stock struct {
	stockKey
	Available     int64     `json:"available_quantity"`
	Reserved      int64     `json:"reserved_quantity"`
	OrderReserved int64     `json:"order_reserved_quantity"`
	LastEventAt   time.Time `json:"last_event_at"`
	SupplierID    *string   `json:"supplier_id"`
	writeTime     int64
}

type total struct {
	ProductID string `json:"product_id"`
	Available int64  `json:"total_available"`
	Reserved  int64  `json:"total_reserved"`
	writeTime int64
}

type order struct {
	ID          string    `json:"order_id"`
	Status      string    `json:"status"`
	Items       []item    `json:"items"`
	LastEventAt time.Time `json:"last_event_at"`
	writeTime   int64
}

type receipt struct {
	ID        string    `json:"event_id"`
	Type      string    `json:"event_type"`
	Time      time.Time `json:"timestamp"`
	Status    string    `json:"status"`
	Partition int32     `json:"partition"`
	Offset    int64     `json:"offset"`
	Version   int       `json:"schema_version"`
	Supplier  *string   `json:"supplier_id"`
}

const stockColumns = `product_id, zone_id, available_quantity, reserved_quantity,
	order_reserved_quantity, last_event_at, supplier_id, writetime(available_quantity)`

func (s *stock) columns() []any {
	return []any{&s.ProductID, &s.ZoneID, &s.Available, &s.Reserved, &s.OrderReserved, &s.LastEventAt, &s.SupplierID, &s.writeTime}
}

func (db store) stock(ctx context.Context, key stockKey) (stock, error) {
	s := stock{stockKey: key}
	err := db.Query("SELECT "+stockColumns+" FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?",
		key.ProductID, key.ZoneID).WithContext(ctx).Scan(s.columns()...)
	return s, err
}

func (db store) productZones(ctx context.Context, id string) ([]stock, error) {
	rows := db.Query("SELECT "+stockColumns+" FROM inventory_by_product_zone WHERE product_id = ?", id).WithContext(ctx).Iter()
	result := []stock{}
	for {
		var s stock
		if !rows.Scan(s.columns()...) {
			break
		}
		result = append(result, s)
	}
	return result, rows.Close()
}

type zoneStock struct {
	ProductID string `json:"product_id"`
	Available int64  `json:"available_quantity"`
	Reserved  int64  `json:"reserved_quantity"`
}

func (db store) zoneStocks(ctx context.Context, id string) ([]zoneStock, error) {
	rows := db.Query(`SELECT product_id, available_quantity, reserved_quantity
		FROM inventory_by_zone WHERE zone_id = ?`, id).WithContext(ctx).Iter()
	result := []zoneStock{}
	var s zoneStock
	for rows.Scan(&s.ProductID, &s.Available, &s.Reserved) {
		result = append(result, s)
	}
	return result, rows.Close()
}

func (db store) total(ctx context.Context, id string) (total, error) {
	t := total{ProductID: id}
	err := db.Query(`SELECT total_available, total_reserved, writetime(total_available)
		FROM inventory_by_product WHERE product_id = ?`, id).WithContext(ctx).Scan(&t.Available, &t.Reserved, &t.writeTime)
	return t, err
}

func (db store) order(ctx context.Context, id string) (order, error) {
	o := order{ID: id}
	err := db.Query(`SELECT status, items, last_event_at, writetime(status)
		FROM orders_by_id WHERE order_id = ?`, id).WithContext(ctx).Scan(&o.Status, &o.Items, &o.LastEventAt, &o.writeTime)
	return o, err
}

func (db store) receipt(ctx context.Context, id string) (receipt, error) {
	r := receipt{ID: id}
	err := db.Query(`SELECT event_type, event_time, status, kafka_partition, kafka_offset, schema_version, supplier_id
		FROM processed_events WHERE event_id = ?`, id).WithContext(ctx).
		Scan(&r.Type, &r.Time, &r.Status, &r.Partition, &r.Offset, &r.Version, &r.Supplier)
	if err == nil && r.Status == "" {
		r.Status = "PENDING"
	}
	return r, err
}

func (db store) checkCapacity(ctx context.Context, zone string, added int64) error {
	var capacity int64
	err := db.Query("SELECT capacity FROM zones WHERE zone_id = ?", zone).WithContext(ctx).Scan(&capacity)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var available, reserved int64
	err = db.Query(`SELECT SUM(available_quantity), SUM(reserved_quantity)
		FROM inventory_by_zone WHERE zone_id = ?`, zone).WithContext(ctx).Scan(&available, &reserved)
	if err == nil && available+reserved+added > capacity {
		return invalid("capacity of zone %s is %d", zone, capacity)
	}
	return err
}
