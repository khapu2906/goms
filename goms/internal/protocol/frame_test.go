package protocol

import (
	"bytes"
	"strings"
	"testing"
)

func TestWriteThenReadFrame(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteFrame(&buf, []byte("Hello GoMS!")); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame() error = %v", err)
	}

	if string(got) != "Hello GoMS!" {
		t.Fatalf("got %q, want %q", got, "Hello GoMS!")
	}
}

func TestReadFrameEmptyPayload(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteFrame(&buf, []byte{}); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame() error = %v", err)
	}

	if len(got) != 0 {
		t.Fatalf("got %d bytes, want 0", len(got))
	}
}

func TestReadFramePartialLength(t *testing.T) {
	buf := bytes.NewBuffer([]byte{0x00, 0x00})

	if _, err := ReadFrame(buf); err == nil {
		t.Fatal("expected error for truncated length prefix, got nil")
	}
}

func TestReadFrameTruncatedPayload(t *testing.T) {
	var buf bytes.Buffer

	if err := WriteFrame(&buf, []byte("Hello")); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	truncated := bytes.NewReader(buf.Bytes()[:buf.Len()-2])

	if _, err := ReadFrame(truncated); err == nil {
		t.Fatal("expected error for truncated payload, got nil")
	}
}

func TestReadFrameLargePayload(t *testing.T) {
	var buf bytes.Buffer

	payload := []byte(strings.Repeat("x", 1<<20)) // 1 MB

	if err := WriteFrame(&buf, payload); err != nil {
		t.Fatalf("WriteFrame() error = %v", err)
	}

	got, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame() error = %v", err)
	}

	if len(got) != len(payload) {
		t.Fatalf("got %d bytes, want %d", len(got), len(payload))
	}
}

func BenchmarkWriteFrame(b *testing.B) {
	payload := []byte("Hello GoMS!")
	var buf bytes.Buffer

	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		buf.Reset()
		_ = WriteFrame(&buf, payload)
	}
}

func BenchmarkReadFrame(b *testing.B) {
	payload := []byte("Hello GoMS!")
	var buf bytes.Buffer
	_ = WriteFrame(&buf, payload)
	framed := buf.Bytes()

	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, _ = ReadFrame(bytes.NewReader(framed))
	}
}
