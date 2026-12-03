package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/hamba/avro/v2"
)

const (
	receiptSubject   = "warehouse.ProductReceived"
	operationSubject = "warehouse.WarehouseOperation"
)

type schemaFile struct {
	subject string
	version int
	path    string
}

var schemaFiles = []schemaFile{
	{receiptSubject, 1, "schemas/product_received_v1.avsc"},
	{receiptSubject, 2, "schemas/product_received_v2.avsc"},
	{operationSubject, 1, "schemas/warehouse_operation_v1.avsc"},
}

type schemaRegistry struct {
	url    string
	client *http.Client
}

func (r schemaRegistry) request(ctx context.Context, method, path string, body any, result any) error {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, r.url+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("registry %s %s: %s: %s", method, path, resp.Status, msg)
	}
	if result == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(result)
}

func (r schemaRegistry) register(ctx context.Context) error {
	for _, file := range schemaFiles {
		data, err := os.ReadFile(file.path)
		if err != nil {
			return err
		}
		body := map[string]string{"schemaType": "AVRO", "schema": string(data)}
		if file.version == 1 {
			err = r.request(ctx, "PUT", "/config/"+file.subject, map[string]string{"compatibility": "BACKWARD"}, nil)
		} else {
			var check struct {
				Compatible bool `json:"is_compatible"`
			}
			path := "/compatibility/subjects/" + file.subject + "/versions/" + strconv.Itoa(file.version-1)
			err = r.request(ctx, "POST", path, body, &check)
			if err == nil && !check.Compatible {
				return fmt.Errorf("%s v%d is incompatible", file.subject, file.version)
			}
		}
		if err != nil {
			return err
		}
		if err := r.request(ctx, "POST", "/subjects/"+file.subject+"/versions", body, nil); err != nil {
			return err
		}
		log.Printf("registered %s v%d", file.subject, file.version)
	}
	return nil
}

type writerSchema struct {
	id      uint32
	subject string
	version int
	schema  avro.Schema
	reader  avro.Schema
}

type schemas []writerSchema

func (r schemaRegistry) load(ctx context.Context) (schemas, error) {
	var result schemas
	for _, file := range schemaFiles {
		var reply struct {
			ID     uint32 `json:"id"`
			Schema string `json:"schema"`
		}
		path := "/subjects/" + file.subject + "/versions/" + strconv.Itoa(file.version)
		if err := r.request(ctx, "GET", path, nil, &reply); err != nil {
			return nil, err
		}
		schema, err := avro.Parse(reply.Schema)
		if err != nil {
			return nil, err
		}
		if file.subject == receiptSubject && file.version == 2 {
			v1, err := result.byVersion(receiptSubject, 1)
			if err != nil {
				return nil, err
			}
			v1.reader, err = avro.NewSchemaCompatibility().Resolve(schema, v1.schema)
			if err != nil {
				return nil, err
			}
		}
		result = append(result, writerSchema{reply.ID, file.subject, file.version, schema, schema})
	}
	return result, nil
}

func (s schemas) byVersion(subject string, version int) (*writerSchema, error) {
	for i := range s {
		if s[i].subject == subject && s[i].version == version {
			return &s[i], nil
		}
	}
	return nil, fmt.Errorf("unsupported version %d for %s", version, subject)
}

func (s schemas) encode(e event, version int) ([]byte, error) {
	subject := operationSubject
	if e.Type == received {
		subject = receiptSubject
	}
	if e.SupplierID != nil && (subject != receiptSubject || version == 1) {
		return nil, errors.New("supplier_id requires ProductReceived v2")
	}
	writer, err := s.byVersion(subject, version)
	if err != nil {
		return nil, err
	}
	data, err := avro.Marshal(writer.schema, e)
	if err != nil {
		return nil, err
	}
	header := make([]byte, 5)
	binary.BigEndian.PutUint32(header[1:], writer.id)
	return append(header, data...), nil
}

func (s schemas) writer(data []byte) (writerSchema, error) {
	if len(data) < 5 || data[0] != 0 {
		return writerSchema{}, errors.New("invalid Avro header")
	}
	id := binary.BigEndian.Uint32(data[1:5])
	for _, writer := range s {
		if writer.id == id {
			return writer, nil
		}
	}
	return writerSchema{}, fmt.Errorf("unknown schema id %d", id)
}

func (s schemas) decode(data []byte) (*event, int, error) {
	writer, err := s.writer(data)
	if err != nil {
		return nil, 0, err
	}
	var e event
	if err := readAvro(writer.reader, data[5:], &e); err != nil {
		return nil, 0, err
	}
	if (writer.subject == receiptSubject) != (e.Type == received) {
		return &e, writer.version, fmt.Errorf("event_type %q does not match %s", e.Type, writer.subject)
	}
	return &e, writer.version, nil
}

func readAvro(schema avro.Schema, data []byte, target any) error {
	reader := avro.NewReader(nil, 0).Reset(data)
	reader.ReadVal(schema, target)
	if reader.Error != nil {
		return reader.Error
	}
	reader.Peek()
	if !errors.Is(reader.Error, io.EOF) {
		return errors.New("extra bytes after Avro record")
	}
	return nil
}
