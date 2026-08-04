package protocol

import (
	"bytes"
	"testing"
)

func TestWriteThenReadRequestHeader(t *testing.T) {
	var buf bytes.Buffer

	want := RequestHeader{
		APIKey:        APIKeyPing,
		APIVersion:    0,
		CorrelationID: 42,
		ClientID:      "test-client",
	}

	if err := WriteRequestHeader(&buf, want); err != nil {
		t.Fatalf("WriteRequestHeader() error = %v", err)
	}

	got, err := ReadRequestHeader(&buf)
	if err != nil {
		t.Fatalf("ReadRequestHeader() error = %v", err)
	}

	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestReadRequestHeaderEmptyClientID(t *testing.T) {
	var buf bytes.Buffer

	want := RequestHeader{APIKey: 1, APIVersion: 2, CorrelationID: 3, ClientID: ""}

	if err := WriteRequestHeader(&buf, want); err != nil {
		t.Fatalf("WriteRequestHeader() error = %v", err)
	}

	got, err := ReadRequestHeader(&buf)
	if err != nil {
		t.Fatalf("ReadRequestHeader() error = %v", err)
	}

	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestReadRequestHeaderTruncated(t *testing.T) {
	buf := bytes.NewBuffer([]byte{0x00})

	if _, err := ReadRequestHeader(buf); err == nil {
		t.Fatal("expected error for truncated header, got nil")
	}
}

func TestWriteThenReadResponseHeader(t *testing.T) {
	var buf bytes.Buffer

	want := ResponseHeader{CorrelationID: 7}

	if err := WriteResponseHeader(&buf, want); err != nil {
		t.Fatalf("WriteResponseHeader() error = %v", err)
	}

	got, err := ReadResponseHeader(&buf)
	if err != nil {
		t.Fatalf("ReadResponseHeader() error = %v", err)
	}

	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
