package broker

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/khapu2906/goms/internal/protocol"
)

func buildRequestFrame(t *testing.T, apiKey int16, correlationID int32, body []byte) []byte {
	t.Helper()

	var buf bytes.Buffer

	header := protocol.RequestHeader{
		APIKey:        apiKey,
		APIVersion:    0,
		CorrelationID: correlationID,
		ClientID:      "test",
	}

	if err := protocol.WriteRequestHeader(&buf, header); err != nil {
		t.Fatalf("WriteRequestHeader() error = %v", err)
	}

	buf.Write(body)

	return buf.Bytes()
}

func TestDispatchRoutesToRegisteredHandler(t *testing.T) {
	d := NewDispatcher()
	d.Register(protocol.APIKeyPing, PingHandler)

	frame := buildRequestFrame(t, protocol.APIKeyPing, 5, []byte("hello"))

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}

	r := bytes.NewReader(resp)

	header, err := protocol.ReadResponseHeader(r)
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}

	if header.CorrelationID != 5 {
		t.Fatalf("got correlation id %d, want 5", header.CorrelationID)
	}

	body := make([]byte, r.Len())
	if _, err := r.Read(body); err != nil {
		t.Fatalf("read body: %v", err)
	}

	if string(body) != "hello" {
		t.Fatalf("got body %q, want %q", body, "hello")
	}
}

func TestDispatchUnknownAPIKey(t *testing.T) {
	d := NewDispatcher()

	frame := buildRequestFrame(t, 999, 1, nil)

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v, want nil (connection should stay open)", err)
	}

	header, err := protocol.ReadResponseHeader(bytes.NewReader(resp))
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}

	if header.CorrelationID != 1 {
		t.Fatalf("got correlation id %d, want 1", header.CorrelationID)
	}
	if header.ErrorCode != protocol.ErrorUnknownAPIKey {
		t.Fatalf("got error code %d, want %d", header.ErrorCode, protocol.ErrorUnknownAPIKey)
	}
}

func TestDispatchUnregisteredHandlerLeavesOthersWorking(t *testing.T) {
	d := NewDispatcher()
	d.Register(protocol.APIKeyPing, PingHandler)

	frame := buildRequestFrame(t, protocol.APIKeyAPIVersions, 1, nil)

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}

	header, err := protocol.ReadResponseHeader(bytes.NewReader(resp))
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}
	if header.ErrorCode != protocol.ErrorUnknownAPIKey {
		t.Fatalf("got error code %d, want %d", header.ErrorCode, protocol.ErrorUnknownAPIKey)
	}

	// Ping should still work, on the same connection/dispatcher.
	frame = buildRequestFrame(t, protocol.APIKeyPing, 2, []byte("ok"))

	if _, err := d.Dispatch(frame); err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}
}

func TestEchoHandlerUppercasesBody(t *testing.T) {
	d := NewDispatcher()
	d.Register(protocol.APIKeyEcho, EchoHandler)

	frame := buildRequestFrame(t, protocol.APIKeyEcho, 7, []byte("hello world"))

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}

	r := bytes.NewReader(resp)

	header, err := protocol.ReadResponseHeader(r)
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}

	if header.CorrelationID != 7 {
		t.Fatalf("got correlation id %d, want 7", header.CorrelationID)
	}

	body := make([]byte, r.Len())
	if _, err := r.Read(body); err != nil {
		t.Fatalf("read body: %v", err)
	}

	if string(body) != "HELLO WORLD" {
		t.Fatalf("got body %q, want %q", body, "HELLO WORLD")
	}
}

func TestDispatchSuccessHasErrorCodeNone(t *testing.T) {
	d := NewDispatcher()
	d.Register(protocol.APIKeyPing, PingHandler)

	frame := buildRequestFrame(t, protocol.APIKeyPing, 1, []byte("hi"))

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}

	header, err := protocol.ReadResponseHeader(bytes.NewReader(resp))
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}
	if header.ErrorCode != protocol.ErrorNone {
		t.Fatalf("got error code %d, want %d", header.ErrorCode, protocol.ErrorNone)
	}
}

func TestDispatchHandlerErrorReturnsErrorResponse(t *testing.T) {
	d := NewDispatcher()
	d.Register(protocol.APIKeyPing, func(body []byte) ([]byte, error) {
		return nil, fmt.Errorf("boom")
	})

	frame := buildRequestFrame(t, protocol.APIKeyPing, 3, nil)

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v, want nil (connection should stay open)", err)
	}

	header, err := protocol.ReadResponseHeader(bytes.NewReader(resp))
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}
	if header.ErrorCode != protocol.ErrorInternal {
		t.Fatalf("got error code %d, want %d", header.ErrorCode, protocol.ErrorInternal)
	}
}

func TestAPIVersionsHandlerListsSupportedAPIs(t *testing.T) {
	d := NewDispatcher()
	d.Register(protocol.APIKeyAPIVersions, APIVersionsHandler)

	frame := buildRequestFrame(t, protocol.APIKeyAPIVersions, 1, nil)

	resp, err := d.Dispatch(frame)
	if err != nil {
		t.Fatalf("Dispatch() error = %v", err)
	}

	r := bytes.NewReader(resp)

	if _, err := protocol.ReadResponseHeader(r); err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}

	if r.Len() == 0 {
		t.Fatal("expected non-empty ApiVersions body")
	}
}

func TestParseAPIVersionsRequest(t *testing.T) {
	var buf bytes.Buffer
	if err := protocol.WriteString(&buf, "goms-client"); err != nil {
		t.Fatalf("WriteString() error = %v", err)
	}
	if err := protocol.WriteString(&buf, "0.1.0"); err != nil {
		t.Fatalf("WriteString() error = %v", err)
	}

	req, err := ParseAPIVersionsRequest(buf.Bytes())
	if err != nil {
		t.Fatalf("ParseAPIVersionsRequest() error = %v", err)
	}

	if req.ClientSoftwareName != "goms-client" {
		t.Fatalf("got client software name %q, want %q", req.ClientSoftwareName, "goms-client")
	}
	if req.ClientSoftwareVersion != "0.1.0" {
		t.Fatalf("got client software version %q, want %q", req.ClientSoftwareVersion, "0.1.0")
	}
}

func TestAPIVersionsHandlerAcceptsClientSoftwareBody(t *testing.T) {
	var body bytes.Buffer
	if err := protocol.WriteString(&body, "goms-client"); err != nil {
		t.Fatalf("WriteString() error = %v", err)
	}
	if err := protocol.WriteString(&body, "0.1.0"); err != nil {
		t.Fatalf("WriteString() error = %v", err)
	}

	if _, err := APIVersionsHandler(body.Bytes()); err != nil {
		t.Fatalf("APIVersionsHandler() error = %v", err)
	}
}
