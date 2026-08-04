# Chapter 3 — Request Dispatcher

> *"A broker that only echoes bytes isn't a broker yet — it's a mirror."*

---

# Goal

Right now, our broker treats every frame as an anonymous blob: read it, print it, send back `"ACK"`. It has no idea what a client is actually asking for.

In this chapter, we teach the broker to understand **requests**. Every frame will now carry a structured header — the same shape Kafka's real wire protocol uses — describing which API is being called. The broker will route each request to the correct handler instead of hardcoding one behavior for everything.

By the end of this chapter:

```text
             +-------------+
             |    Client   |
             +-------------+
                    │
             Framed Request
        [ RequestHeader | Body ]
                    │
                    ▼
          +------------------+
          |      Broker      |
          |------------------|
          | Parse Header     |
          | Dispatch(APIKey) |
          | Call Handler     |
          | Write Response   |
          +------------------+
```

We'll implement two real API calls: a `Ping` (to prove the plumbing works), and Kafka's actual `ApiVersions` request — the first thing every real Kafka client sends when it connects.

---

# Learning Objectives

By the end of this chapter, you will understand:

* Kafka's real `RequestHeader` shape: API key, API version, correlation ID, client ID
* Why a `correlation_id` is necessary even on a single TCP connection
* How to encode/decode length-prefixed strings in a binary protocol
* The dispatcher pattern: `map[int16]Handler` for routing by request type
* How to decouple a `network` package from business logic using dependency injection
* Why `ApiVersions` (API key 18) is the first request every real Kafka client sends

---

# Why "Print the Payload" Doesn't Scale

Chapter 1's broker had exactly one behavior, no matter what a client sent:

```go
payload, _ := protocol.ReadFrame(c.conn)
log.Println(string(payload))
protocol.WriteFrame(c.conn, []byte("ACK"))
```

That's fine for one demo. But a real broker needs to support many different operations — `Produce`, `Fetch`, `ListTopics`, `ApiVersions`, and dozens more in real Kafka. Each needs different request/response shapes and different logic.

We need a way to answer two questions for every incoming frame:

1. **What is this request asking for?**
2. **Where does the logic that handles it live?**

That's what a **request header** and a **dispatcher** give us.

---

# Kafka's Real Request Header

Every request Kafka's real clients send begins with the same header, before any request-specific fields:

```text
+------------------------+
| API Key       (int16)  |
+------------------------+
| API Version   (int16)  |
+------------------------+
| Correlation ID (int32) |
+------------------------+
| Client ID     (string) |
+------------------------+
| Request Body           |
+------------------------+
```

* **API Key** — which operation this is (`Produce` = 0, `Fetch` = 1, `ApiVersions` = 18, ...).
* **API Version** — which revision of that request's schema the client is using. Kafka's wire protocol has changed many times over the years; the version field lets old and new clients talk to the same broker.
* **Correlation ID** — a number the client picks. The broker copies it into the response unchanged.
* **Client ID** — a human-readable string clients send for logging/metrics on the broker side (not used for authentication).

## Why Correlation ID, on a Single Connection?

This one confuses people at first — if a client sends one request and waits for one response, why tag it with an ID at all?

Two reasons:

**Real Kafka clients pipeline requests.** A producer can fire off several requests on the same TCP connection without waiting for each response before sending the next. Responses can then come back in a different order than they were requested (out-of-order completion, in-order arrival isn't guaranteed once pipelining and multiple partitions/brokers are involved). The correlation ID is how the client's networking layer matches each response back to the promise/callback that's waiting for it.

**It's cheap, and it future-proofs the protocol.** Even our own broker doesn't pipeline yet — but by including the field now, our wire format is already compatible with a future chapter that adds it, without a breaking protocol change.

---

# Our First Real API — ApiVersions

We now need at least one real, meaningful API to route requests to. Instead of inventing something arbitrary, we implement the one real Kafka clients send *first*, before anything else: **ApiVersions** (API key `18`).

Its purpose: the client asks the broker "which API versions do you support?", and the broker answers with a list of `(api_key, min_version, max_version)` tuples. This is how a Kafka client avoids sending a request format the broker can't parse.

```text
Client                          Broker
   │                               │
   ├── ApiVersions Request ───────▶│
   │                               │  "I support Ping v0,
   │                               │   ApiVersions v0"
   │◀── ApiVersions Response ──────┤
   │                               │
   ├── (now knows what it can send)
```

We keep our `Ping` API from Chapter 1 too — it's a good sanity check, and it's now a first-class, dispatched API instead of the broker's only behavior.

---

# Designing the Response Envelope

Responses get a matching, much simpler header — just the correlation ID:

```text
+------------------------+
| Correlation ID (int32) |
+------------------------+
| Response Body          |
+------------------------+
```

The client reads the correlation ID first, matches it against the request it sent, and then interprets the rest of the bytes according to whichever API it called.

---

# Part 2 — Implementing the Dispatcher

## Step 1 — Encode the Request and Response Headers

Create:

```text
internal/protocol/header.go
```

```go
package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

type RequestHeader struct {
	APIKey        int16
	APIVersion    int16
	CorrelationID int32
	ClientID      string
}

func ReadRequestHeader(r io.Reader) (RequestHeader, error) {
	var h RequestHeader

	if err := binary.Read(r, binary.BigEndian, &h.APIKey); err != nil {
		return h, fmt.Errorf("protocol: read api key: %w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &h.APIVersion); err != nil {
		return h, fmt.Errorf("protocol: read api version: %w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &h.CorrelationID); err != nil {
		return h, fmt.Errorf("protocol: read correlation id: %w", err)
	}

	clientID, err := readString(r)
	if err != nil {
		return h, fmt.Errorf("protocol: read client id: %w", err)
	}
	h.ClientID = clientID

	return h, nil
}

func WriteRequestHeader(w io.Writer, h RequestHeader) error {
	if err := binary.Write(w, binary.BigEndian, h.APIKey); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, h.APIVersion); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, h.CorrelationID); err != nil {
		return err
	}
	return writeString(w, h.ClientID)
}

type ResponseHeader struct {
	CorrelationID int32
}

func ReadResponseHeader(r io.Reader) (ResponseHeader, error) {
	var h ResponseHeader
	err := binary.Read(r, binary.BigEndian, &h.CorrelationID)
	return h, err
}

func WriteResponseHeader(w io.Writer, h ResponseHeader) error {
	return binary.Write(w, binary.BigEndian, h.CorrelationID)
}

func readString(r io.Reader) (string, error) {
	var length int16
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return "", err
	}
	if length < 0 {
		return "", fmt.Errorf("protocol: negative string length %d", length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func writeString(w io.Writer, s string) error {
	if err := binary.Write(w, binary.BigEndian, int16(len(s))); err != nil {
		return err
	}
	_, err := w.Write([]byte(s))
	return err
}
```

Notice `readString`/`writeString` are unexported helpers. Every string field in this protocol — client IDs, later topic names, consumer group IDs — will reuse them. This is the same length-prefixed idea from Chapter 1's frame, just nested one level deeper: a string is a tiny frame inside a frame.

## Step 2 — Define API Keys

Create:

```text
internal/protocol/apikeys.go
```

```go
package protocol

const (
	APIKeyPing        int16 = 0
	APIKeyAPIVersions int16 = 18
)
```

`18` isn't arbitrary — it's Kafka's real `ApiVersions` key. Keeping our numbering compatible where it costs us nothing is a small habit that pays off if we ever want to test this broker against a real Kafka client library later in the series.

## Step 3 — Build the Dispatcher

This is new territory: our first package outside `network` and `protocol`. Per our package rules, `network` isn't allowed to know what an API key means, and `protocol` isn't allowed to know what a `Ping` *does*. Something has to sit between them — that's `broker`.

Create:

```text
internal/broker/dispatcher.go
```

```go
package broker

import (
	"bytes"
	"fmt"
	"io"

	"github.com/khapu2906/goms/internal/protocol"
)

// Handler processes one request body and returns the response body.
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
		return nil, fmt.Errorf("broker: unknown api key %d", header.APIKey)
	}

	respBody, err := handler(body)
	if err != nil {
		return nil, fmt.Errorf("broker: handler for api key %d: %w", header.APIKey, err)
	}

	var buf bytes.Buffer

	respHeader := protocol.ResponseHeader{CorrelationID: header.CorrelationID}
	if err := protocol.WriteResponseHeader(&buf, respHeader); err != nil {
		return nil, err
	}
	if _, err := buf.Write(respBody); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}
```

`Dispatch` takes a raw frame in, and returns a raw frame out. Everything about sockets stays in `network`; everything about "what does API key 18 mean" stays here.

## Step 4 — Write the Handlers

Create:

```text
internal/broker/handlers.go
```

```go
package broker

import (
	"bytes"
	"encoding/binary"

	"github.com/khapu2906/goms/internal/protocol"
)

func PingHandler(body []byte) ([]byte, error) {
	return body, nil
}

type apiVersion struct {
	APIKey     int16
	MinVersion int16
	MaxVersion int16
}

var supportedAPIs = []apiVersion{
	{APIKey: protocol.APIKeyPing, MinVersion: 0, MaxVersion: 0},
	{APIKey: protocol.APIKeyAPIVersions, MinVersion: 0, MaxVersion: 0},
}

func APIVersionsHandler(body []byte) ([]byte, error) {
	var buf bytes.Buffer

	if err := binary.Write(&buf, binary.BigEndian, int16(len(supportedAPIs))); err != nil {
		return nil, err
	}

	for _, api := range supportedAPIs {
		if err := binary.Write(&buf, binary.BigEndian, api); err != nil {
			return nil, err
		}
	}

	return buf.Bytes(), nil
}
```

`binary.Write` can serialize a whole struct at once as long as every field is a fixed-size type (here, three `int16`s) — no need to write each field by hand.

## Step 5 — Decouple `network` From `broker`

Chapter 1's `Connection` hardcoded the echo logic directly:

```go
payload, _ := protocol.ReadFrame(c.conn)
protocol.WriteFrame(c.conn, []byte("ACK"))
```

That has to change. `network` shouldn't know a `Dispatcher` exists — it should just accept *any function* that turns a request frame into a response frame, and call it. This is dependency injection: `network` depends on a `func([]byte) ([]byte, error)` shape, not on `broker` itself.

`internal/network/connection.go` becomes:

```go
package network

import (
	"errors"
	"io"
	"log"
	"net"

	"github.com/khapu2906/goms/internal/protocol"
)

// Handler processes one request frame and returns the response frame.
type Handler func(frame []byte) ([]byte, error)

type Connection struct {
	conn    net.Conn
	handler Handler
}

func NewConnection(conn net.Conn, handler Handler) *Connection {
	return &Connection{conn: conn, handler: handler}
}

func (c *Connection) Handle() {
	defer c.conn.Close()

	log.Printf("Accepted connection from %s", c.conn.RemoteAddr())

	for {
		payload, err := protocol.ReadFrame(c.conn)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Println(err)
			}
			return
		}

		response, err := c.handler(payload)
		if err != nil {
			log.Println(err)
			return
		}

		if err := protocol.WriteFrame(c.conn, response); err != nil {
			log.Println(err)
			return
		}
	}
}
```

Two things changed beyond dependency injection: `Handle()` now **loops**, reading and answering multiple frames per connection (this was Chapter 1's Exercise 1 — now it's load-bearing, since a client will typically send more than one request per connection), and errors from `ReadFrame` are only logged if they aren't a plain `io.EOF` (a client closing the connection cleanly isn't an error worth logging).

`internal/network/listener.go` just needs to accept and forward the handler:

```go
package network

import (
	"log"
	"net"
)

func Listen(addr string, handler Handler) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	log.Printf("Broker listening on %s", addr)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println(err)
			continue
		}

		go NewConnection(conn, handler).Handle()
	}
}
```

## Step 6 — Wire It Together

`cmd/broker/main.go` is where `network`, `protocol`, and `broker` finally meet:

```go
package main

import (
	"log"

	"github.com/khapu2906/goms/internal/broker"
	"github.com/khapu2906/goms/internal/network"
	"github.com/khapu2906/goms/internal/protocol"
)

func main() {
	log.Println("Starting GoMS Broker...")

	dispatcher := broker.NewDispatcher()
	dispatcher.Register(protocol.APIKeyPing, broker.PingHandler)
	dispatcher.Register(protocol.APIKeyAPIVersions, broker.APIVersionsHandler)

	if err := network.Listen(":9092", dispatcher.Dispatch); err != nil {
		log.Fatal(err)
	}
}
```

This is the only file in the project that imports all three packages. That's intentional — `main` is allowed to know about everything; nothing else is.

## Step 7 — Update the Client

The test client now needs to build a proper header for each request, and parse a response header back:

```go
package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"

	"github.com/khapu2906/goms/internal/protocol"
)

func main() {
	conn, err := net.Dial("tcp", "localhost:9092")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	messages := []string{"Hello GoMS!", "How are you?", "Kafka is awesome!"}

	for i, msg := range messages {
		correlationID := int32(i + 1)

		if err := sendRequest(conn, protocol.APIKeyPing, correlationID, []byte(msg)); err != nil {
			log.Fatal(err)
		}

		header, body, err := readResponse(conn)
		if err != nil {
			log.Fatal(err)
		}

		fmt.Printf("[correlation %d] Ping replied: %s\n", header.CorrelationID, body)
	}

	if err := sendRequest(conn, protocol.APIKeyAPIVersions, 100, nil); err != nil {
		log.Fatal(err)
	}

	header, body, err := readResponse(conn)
	if err != nil {
		log.Fatal(err)
	}
	printAPIVersions(header.CorrelationID, body)
}

func sendRequest(conn net.Conn, apiKey int16, correlationID int32, body []byte) error {
	var buf bytes.Buffer

	h := protocol.RequestHeader{
		APIKey:        apiKey,
		APIVersion:    0,
		CorrelationID: correlationID,
		ClientID:      "goms-client",
	}

	if err := protocol.WriteRequestHeader(&buf, h); err != nil {
		return err
	}
	buf.Write(body)

	return protocol.WriteFrame(conn, buf.Bytes())
}

func readResponse(conn net.Conn) (protocol.ResponseHeader, []byte, error) {
	frame, err := protocol.ReadFrame(conn)
	if err != nil {
		return protocol.ResponseHeader{}, nil, err
	}

	r := bytes.NewReader(frame)

	header, err := protocol.ReadResponseHeader(r)
	if err != nil {
		return header, nil, err
	}

	body := make([]byte, r.Len())
	if _, err := io.ReadFull(r, body); err != nil {
		return header, nil, err
	}

	return header, body, nil
}

func printAPIVersions(correlationID int32, body []byte) {
	r := bytes.NewReader(body)

	var numAPIs int16
	if err := binary.Read(r, binary.BigEndian, &numAPIs); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("[correlation %d] Broker supports %d API(s):\n", correlationID, numAPIs)

	for i := int16(0); i < numAPIs; i++ {
		var apiKey, minVersion, maxVersion int16
		binary.Read(r, binary.BigEndian, &apiKey)
		binary.Read(r, binary.BigEndian, &minVersion)
		binary.Read(r, binary.BigEndian, &maxVersion)
		fmt.Printf("  api_key=%d versions=[%d,%d]\n", apiKey, minVersion, maxVersion)
	}
}
```

---

# Part 3 — Running the Broker

```bash
go run ./cmd/broker
```

```text
Starting GoMS Broker...
Broker listening on :9092
```

```bash
go run ./cmd/client
```

```text
[correlation 1] Ping replied: Hello GoMS!
[correlation 2] Ping replied: How are you?
[correlation 3] Ping replied: Kafka is awesome!
[correlation 100] Broker supports 2 API(s):
  api_key=0 versions=[0,0]
  api_key=18 versions=[0,0]
```

Notice all four requests went over **one** TCP connection — the loop we added to `Connection.Handle()` is what makes that possible.

---

# Architecture Recap

```text
+----------------+
|     Client     |
+----------------+
        │ TCP, one connection, many requests
        ▼
+-------------------------------------------+
|                  Broker                   |
|--------------------------------------------|
|  network.Listen → network.Connection       |
|         │  ReadFrame() / WriteFrame()      |
|         ▼                                  |
|  broker.Dispatcher.Dispatch(frame)         |
|         │  ReadRequestHeader               |
|         ▼                                  |
|  handlers[APIKey](body) ──▶ response body  |
|         │                                  |
|         ▼                                  |
|  WriteResponseHeader + body                |
+-------------------------------------------+
```

`network` still has zero knowledge of API keys or handlers — it only knows about a `Handler func([]byte) ([]byte, error)`. `protocol` still has zero knowledge of what `Ping` or `ApiVersions` mean — it only knows how to encode/decode headers. `broker` is the only package that connects "what byte pattern is this" to "what should happen because of it."

---

# Exercises

## Exercise 1

Add a third API, `Echo`, that behaves like `Ping` but upper-cases the body before returning it. Register it in `cmd/broker/main.go` with a new API key constant.

## Exercise 2

Right now, an unknown API key causes `Dispatch` to return an error, which closes the connection. Real Kafka instead returns an **error response** with an error code, and keeps the connection open. Design an error response envelope (hint: you'll need a way to distinguish "success" from "failure" in the response header) and wire it in.

## Exercise 3

`APIVersionsHandler` ignores its request body entirely. Real Kafka's `ApiVersions` request (from v3 onward) actually carries the client's own software name/version in the body. Add a `ClientSoftwareName` / `ClientSoftwareVersion` pair to the request body, and log it on the broker side when `ApiVersions` is called.

---

# Deep Dive — How Kafka's Real ApiVersions Response Differs

Our `ApiVersionsHandler` returns a flat list of `(api_key, min_version, max_version)`. Kafka's real response adds a few more fields we've skipped for simplicity:

```text
+---------------------------+
| Error Code       (int16)  |
+---------------------------+
| API Count        (int32)  |
+---------------------------+
| [API Key, Min, Max] × N   |
+---------------------------+
| Throttle Time Ms (int32)  |
+---------------------------+
```

The `Error Code` and `Throttle Time` fields exist because Kafka brokers can be under load and need to tell clients to back off — a concern we'll return to once our broker actually has meaningful load to shed, much later in this series.

---

# Summary

By completing this chapter, you have learned:

* the shape of Kafka's real request/response headers, and why each field exists;
* how to encode length-prefixed strings as a reusable protocol primitive;
* how to build a dispatcher that routes requests by API key;
* how to decouple `network` from business logic using a plain function type;
* how to implement Kafka's real `ApiVersions` handshake.

Our broker now speaks in **requests**, not just bytes — every future API we add (`Produce`, `Fetch`, `ListTopics`, ...) plugs into the same `Dispatcher.Register` pattern.

---

# What's Next?

Everything so far lives only in memory — restart the broker, and every bit of state is gone.

**Chapter 4** starts **Phase 2: Storage**, the part of this series the project's own philosophy calls "the most important phase." We'll implement an append-only log backed by a real file on disk, and write the test that everything after it must keep passing:

```text
append message
      │
      ▼
restart broker
      │
      ▼
message vẫn còn (message is still there)
```

---
