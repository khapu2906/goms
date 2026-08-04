package broker

import (
	"bytes"
	"fmt"
	"io"
	"log"

	"github.com/khapu2906/goms/internal/protocol"
)

type Handler func(body []byte) ([]byte, error)

type Dispatcher struct {
	handlers map[int16]Handler
}

func NewDispatcher() *Dispatcher {
	return &Dispatcher{handlers: make(map[int16]Handler)}
}

func (d *Dispatcher) Register(apiKey int16, handler Handler) {
	d.handlers[apiKey] = handler
}

func (d *Dispatcher) Dispatch(frame []byte) ([]byte, error) {
	r := bytes.NewReader(frame)

	header, err := protocol.ReadRequestHeader(r)
	if err != nil {
		return nil, fmt.Errorf("broker: read request header: %w", err)
	}

	body, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("broker: read request body: %w", err)
	}

	handler, ok := d.handlers[header.APIKey]
	if !ok {
		log.Printf("broker: unknown api key %d", header.APIKey)
		return buildResponse(header.CorrelationID, protocol.ErrorUnknownAPIKey, nil)
	}

	respBody, err := handler(body)
	if err != nil {
		log.Printf("broker: handler for api key %d: %v", header.APIKey, err)
		return buildResponse(header.CorrelationID, protocol.ErrorInternal, nil)
	}

	return buildResponse(header.CorrelationID, protocol.ErrorNone, respBody)
}

func buildResponse(correlationID int32, errorCode int16, body []byte) ([]byte, error) {
	var buf bytes.Buffer

	respHeader := protocol.ResponseHeader{CorrelationID: correlationID, ErrorCode: errorCode}
	if err := protocol.WriteResponseHeader(&buf, respHeader); err != nil {
		return nil, err
	}

	if _, err := buf.Write(body); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}
