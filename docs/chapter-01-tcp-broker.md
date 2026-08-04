# Chapter 1 — Birth of a Broker

> *"Every distributed system begins with a network connection."*

---

# Goal

In this chapter, we will build the **smallest possible message broker**.

At this point, it is **not Kafka**.

It is **not a message queue**.

It does not know what a topic, partition, or message is.

Instead, it only has one responsibility:

* Accept TCP connections
* Receive framed data
* Print the received payload
* Send an acknowledgment back to the client

By the end of this chapter, you will have a fully working TCP broker that looks like this:

```text
             +-------------+
             |   Producer  |
             +-------------+
                    │
             TCP Connection
                    │
                    ▼
          +------------------+
          |      Broker      |
          |------------------|
          | Accept()         |
          | ReadFrame()      |
          | Print Payload    |
          | Write ACK        |
          +------------------+
```

Although simple, this broker represents the first building block of every messaging system.

In the following chapters, we will gradually introduce:

* Topics
* Partitions
* Consumers
* Persistent logs
* Replication
* Leader election

But before we can build any of those components, we must first learn how to communicate over the network.

---

# Learning Objectives

By the end of this chapter, you will understand:

* How a TCP server works
* `net.Listener`
* `net.Conn`
* Goroutines
* `io.Reader`
* `io.Writer`
* Binary protocols
* Length-prefixed framing
* Why Kafka is built on TCP instead of HTTP

More importantly, you will understand **why** Kafka's networking layer is designed this way, rather than simply copying its implementation.

---

# Before We Write Any Code

Let's start with a simple question.

> **Why does Kafka use TCP instead of HTTP?**

At first glance, HTTP seems like an obvious choice.

A producer could simply send:

```http
POST /produce
```

The broker receives the request and replies:

```http
HTTP/1.1 200 OK
```

Simple.

So why didn't Kafka choose HTTP?

---

# The Problem with HTTP

Imagine a producer sending a single message.

HTTP works perfectly.

Now imagine the producer sending:

```
100

1,000

10,000

100,000

1,000,000
```

messages every second.

Every HTTP request must still go through the same pipeline:

```text
HTTP Headers
        │
        ▼
Parse Request
        │
        ▼
Parse Headers
        │
        ▼
Routing
        │
        ▼
Middleware
        │
        ▼
Handler
        │
        ▼
Response
```

Even with persistent connections (HTTP Keep-Alive), every request carries unnecessary metadata and processing overhead.

HTTP is designed for web applications.

Kafka is designed for high-throughput data streaming.

These are fundamentally different workloads.

---

# What Kafka Really Wants

Kafka expects a producer to establish a connection **once** and keep it open.

```
Producer
     │
     ├── Produce
     ├── Produce
     ├── Produce
     ├── Produce
     ├── Produce
     └── Produce
```

The same TCP connection may remain alive for:

* minutes
* hours
* or even days

No repeated handshakes.

No HTTP parsing.

No unnecessary headers.

This is known as a **long-lived TCP connection**.

---

# Kafka Uses a Binary Protocol

Kafka does not transmit:

* HTTP methods
* JSON payloads
* REST endpoints

Instead, every request follows a compact binary format.

A simplified request looks like this:

```text
+----------------------+
| Length               |
+----------------------+
| API Key              |
+----------------------+
| API Version          |
+----------------------+
| Correlation ID       |
+----------------------+
| Request Body         |
+----------------------+
```

Everything is encoded as bytes.

This design minimizes parsing overhead and maximizes throughput.

---

# What Does a Broker Actually Do?

Many people imagine a broker like this:

```
Broker
    │
    ▼
 Topic
    │
    ▼
Partition
```

That is **not** how a broker starts its life.

When a broker first boots, it knows nothing about topics or partitions.

Its responsibilities are surprisingly small:

```
Accept TCP connections
        │
        ▼
Read bytes
        │
        ▼
Write bytes
```

From the operating system's perspective, a broker is simply a TCP server.

Everything else is built on top of this networking layer.

---

# Project Structure

Throughout this chapter, we will organize our project as follows:

```text
goms/

├── cmd/
│   ├── broker/
│   │   └── main.go
│   │
│   └── client/
│       └── main.go
│
├── internal/
│   ├── network/
│   │   ├── listener.go
│   │   └── connection.go
│   │
│   └── protocol/
│       └── frame.go
│
├── go.mod
└── README.md
```

Each package has a **single responsibility**.

This separation will allow us to evolve the broker without tightly coupling networking, protocol parsing, and storage.

---

# The `network` Package

The `network` package is responsible only for TCP communication.

It knows nothing about:

* topics
* partitions
* messages
* producers
* consumers

Its only responsibility is to accept and manage TCP connections.

---

# The `protocol` Package

TCP only transports bytes.

It has no understanding of where one message ends and another begins.

The `protocol` package defines how those bytes are interpreted.

This separation allows us to change the transport layer in the future (for example, QUIC or Unix sockets) without changing the protocol itself.

---

# TCP Is a Byte Stream

This is the single most important concept in this chapter.

Many beginners assume that:

```go
conn.Write(...)
```

corresponds directly to:

```go
conn.Read(...)
```

This assumption is incorrect.

Suppose the client sends:

```
Hello
World
```

The server might receive:

```
Hel
loWo
rld
```

or even:

```
HelloWorld
```

TCP guarantees:

* reliable delivery
* ordered delivery

It **does not preserve message boundaries**.

In other words,

> **TCP is a continuous stream of bytes.**

This is why nearly every binary protocol—including Kafka, Redis, PostgreSQL, and MySQL—implements its own framing protocol.

---

# Designing Our First Frame

The simplest framing strategy is a **length-prefixed frame**.

Each message consists of two parts:

```text
+----------------------+
| uint32 Length        |
+----------------------+
| Payload              |
+----------------------+
```

Suppose the payload is:

```
Hello
```

The transmitted bytes become:

```text
00 00 00 05

48 65 6c 6c 6f
```

The receiver always performs three steps:

1. Read exactly four bytes.
2. Decode the payload length.
3. Read exactly that many bytes.

This simple idea forms the foundation of countless binary protocols, including Kafka.

---

## What's Next?

In **Part 2**, we will implement the entire networking layer from scratch.

By the end of the next section, you will have a working broker capable of:

* accepting TCP connections,
* reading framed messages,
* printing incoming payloads,
* and replying with an `ACK`.

---

# Part 2 — Building the Networking Layer

Until now, we've only discussed the theory behind Kafka's networking model.

It's finally time to write some code.

By the end of this section, we'll have a broker capable of:

* accepting multiple TCP connections,
* receiving framed messages,
* printing incoming payloads,
* sending an acknowledgment back to the client.

Although simple, this is already enough to demonstrate the core networking architecture used by most message brokers.

---

# Step 1 — Create the Project

Initialize a new Go module.

```bash
mkdir goms
cd goms

go mod init github.com/your-name/goms
```

Create the following directory structure.

```text
goms/

├── cmd/
│   ├── broker/
│   │   └── main.go
│   │
│   └── client/
│       └── main.go
│
├── internal/
│   ├── network/
│   │   ├── connection.go
│   │   └── listener.go
│   │
│   └── protocol/
│       └── frame.go
│
└── go.mod
```

At this stage, every package has a very clear responsibility.

| Package      | Responsibility           |
| ------------ | ------------------------ |
| `protocol`   | Encode and decode frames |
| `network`    | TCP communication        |
| `cmd/broker` | Start the broker         |
| `cmd/client` | Test the broker          |

Keeping these responsibilities separate will make future chapters significantly easier.

---

# Step 2 — Implement the Framing Protocol

Create:

```text
internal/protocol/frame.go
```

```go
package protocol

import (
	"encoding/binary"
	"io"
)

func ReadFrame(r io.Reader) ([]byte, error) {

	var length uint32

	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}

	payload := make([]byte, length)

	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}

	return payload, nil
}

func WriteFrame(w io.Writer, payload []byte) error {

	if err := binary.Write(w, binary.BigEndian, uint32(len(payload))); err != nil {
		return err
	}

	_, err := w.Write(payload)

	return err
}
```

---

## Why `io.ReadFull()`?

Many beginners write something like this:

```go
buf := make([]byte, length)

conn.Read(buf)
```

Unfortunately, this is incorrect.

`Read()` **does not guarantee** that the requested number of bytes will be returned.

For example,

```
Need:

11 bytes
```

The first call may return

```
4 bytes
```

The second call

```
5 bytes
```

The third call

```
2 bytes
```

Only after all three reads have completed do we finally have the complete message.

`io.ReadFull()` performs this loop internally and only returns once every requested byte has been received.

Whenever you know the exact number of bytes you expect, `ReadFull()` is almost always the correct choice.

---

# Step 3 — Wrap net.Conn

Create:

```text
internal/network/connection.go
```

```go
package network

import (
	"log"
	"net"

	"github.com/your-name/goms/internal/protocol"
)

type Connection struct {
	conn net.Conn
}

func NewConnection(conn net.Conn) *Connection {
	return &Connection{
		conn: conn,
	}
}

func (c *Connection) Handle() {

	defer c.conn.Close()

	log.Printf("Accepted connection from %s", c.conn.RemoteAddr())

	payload, err := protocol.ReadFrame(c.conn)
	if err != nil {
		log.Println(err)
		return
	}

	log.Printf("Received frame (%d bytes)", len(payload))
	log.Println(string(payload))

	if err := protocol.WriteFrame(c.conn, []byte("ACK")); err != nil {
		log.Println(err)
	}
}
```

---

## Why create a `Connection` type?

Right now it only wraps `net.Conn`.

That might seem unnecessary.

However, in later chapters we will gradually extend this object with:

```go
type Connection struct {
	conn net.Conn

	id string

	clientID string

	lastHeartbeat time.Time

	bytesRead uint64

	bytesWritten uint64

	authenticated bool
}
```

If we work directly with `net.Conn`, introducing these features later becomes much harder.

Creating a small wrapper now gives us room to grow without changing the overall architecture.

---

# Step 4 — Start Listening

Create:

```text
internal/network/listener.go
```

```go
package network

import (
	"log"
	"net"
)

func Listen(addr string) error {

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

		go NewConnection(conn).Handle()
	}
}
```

---

## Why one goroutine per connection?

Imagine two producers.

```
Producer A

Producer B
```

If we handled connections sequentially,

```
Accept A

↓

Process A

↓

Accept B
```

Producer B would be forced to wait.

Instead,

```
Accept A

↓

goroutine A

Accept B

↓

goroutine B

Accept C

↓

goroutine C
```

Every connection can now progress independently.

This concurrency model is one of the reasons Go is particularly well suited for networking software.

---

# Step 5 — Start the Broker

Create:

```
cmd/broker/main.go
```

```go
package main

import (
	"log"

	"github.com/your-name/goms/internal/network"
)

func main() {

	log.Println("Starting GoMS Broker...")

	if err := network.Listen(":9092"); err != nil {
		log.Fatal(err)
	}
}
```

That's it.

No configuration.

No topics.

No partitions.

Just a TCP server.

---

# Step 6 — Build a Test Client

Create:

```
cmd/client/main.go
```

```go
package main

import (
	"fmt"
	"log"
	"net"

	"github.com/your-name/goms/internal/protocol"
)

func main() {

	conn, err := net.Dial("tcp", "localhost:9092")
	if err != nil {
		log.Fatal(err)
	}

	defer conn.Close()

	messages := []string{
		"Hello GoMS!",
		"How are you?",
		"This is Chapter 1",
		"Kafka is awesome!",
	}

	for _, msg := range messages {

		if err := protocol.WriteFrame(conn, []byte(msg)); err != nil {
			log.Fatal(err)
		}

		reply, err := protocol.ReadFrame(conn)
		if err != nil {
			log.Fatal(err)
		}

		fmt.Printf("Broker replied: %s\n", reply)
	}
}
```

Notice that both the client and the broker reuse exactly the same framing implementation.

This is intentional.

A protocol should be completely independent of the networking layer.

Any application that understands the protocol can communicate with the broker.

---

# Architecture Recap

At this point, our architecture looks like this:

```text
              +----------------+
              |    Client      |
              +----------------+
                       │
                       │ TCP
                       ▼
        +-------------------------------+
        |          Broker               |
        |-------------------------------|
        |  net.Listener                 |
        |       │                       |
        |       ▼                       |
        | Accept Connection             |
        |       │                       |
        |       ▼                       |
        |   Connection                  |
        |       │                       |
        |       ▼                       |
        | protocol.ReadFrame()          |
        |       │                       |
        |       ▼                       |
        | Print Payload                 |
        |       │                       |
        |       ▼                       |
        | protocol.WriteFrame()         |
        +-------------------------------+
```

Notice that there is still no concept of:

* Topic
* Producer
* Consumer
* Partition
* Offset

Those concepts belong to higher layers.

Right now, our broker only understands bytes.

---

# Part 3 — Running the Broker

Everything is finally in place.

Let's run our broker for the first time.

Start the broker:

```bash
go run ./cmd/broker
```

Expected output:

```text
2026/08/01 10:15:41 Starting GoMS Broker...
2026/08/01 10:15:41 Broker listening on :9092
```

The broker is now waiting for incoming TCP connections.

Open another terminal and run the client.

```bash
go run ./cmd/client
```

Client output:

```text
Broker replied: ACK
```

Meanwhile, the broker prints:

```text
2026/08/01 10:16:03 Accepted connection from 127.0.0.1:54092

2026/08/01 10:16:03 Received frame (11 bytes)

Hello GoMS!
```

Congratulations.

You have just built your first message broker.

It is small.

It is simple.

But it already demonstrates the same networking principles used by Kafka, Redis, PostgreSQL, and many other distributed systems.

---

# Understanding What Just Happened

Let's review the complete request flow.

```text
Client
    │
    │ Connect
    ▼
Broker
    │
    │ Accept()
    ▼
Connection
    │
    │ ReadFrame()
    ▼
Payload
    │
    │ Print
    ▼
WriteFrame("ACK")
    │
    ▼
Client
```

Even though the implementation is small, several important things happened behind the scenes:

1. A TCP connection was established.
2. The client encoded a binary frame.
3. The broker decoded that frame.
4. The broker processed the payload.
5. The broker sent another framed response.

This request/response cycle is the foundation upon which the rest of our broker will be built.

---

# Why We Introduced a Frame

You may wonder why we didn't simply call:

```go
conn.Read(buffer)
```

instead of implementing our own framing protocol.

The answer is simple:

**TCP transports streams, not messages.**

Without a framing protocol, the broker would never know where one request ends and the next begins.

For example, suppose the client sends two messages:

```text
Hello
World
```

The operating system might deliver:

```text
HelloWorld
```

or

```text
Hel

loWo

rld
```

Both are perfectly valid TCP behavior.

Our length-prefixed frame solves this problem by explicitly telling the receiver exactly how many bytes belong to the next message.

---

# Why We Created Multiple Packages

You may also notice that the project already contains multiple packages even though the broker is still tiny.

```
internal/

    network/

    protocol/
```

This separation is intentional.

Networking should never know how messages are encoded.

Likewise, the protocol layer should never know how sockets are created.

Keeping these responsibilities separate makes the project easier to extend as new features are added.

Later chapters will introduce additional packages:

```text
internal/

    network/

    protocol/

    broker/

    storage/

    topic/

    partition/

    consumer/
```

Because the networking layer is already isolated, none of those features will require us to rewrite the TCP server.

---

# Current Limitations

Our broker is intentionally minimal.

Right now it has several limitations.

* It handles only one frame per connection.
* Messages exist only in memory.
* No persistence.
* No topics.
* No consumers.
* No offsets.
* No replication.
* No authentication.
* No configuration.

These limitations are not mistakes.

They are deliberate.

Each chapter introduces **exactly one new idea**.

Learning one concept at a time is significantly easier than trying to understand the entire Kafka architecture all at once.

---

# Exercises

Before moving to the next chapter, try implementing the following improvements on your own.

## Exercise 1

Modify `Connection.Handle()` so that a client can send multiple frames over the same TCP connection.

Hint:

```go
for {
    payload, err := protocol.ReadFrame(...)
}
```

---

## Exercise 2

Print the remote client address together with every received message.

Example:

```text
[127.0.0.1:54123]

Hello GoMS!
```

---

## Exercise 3

Reject frames larger than 1 MB.

Think about where this validation belongs.

Should it be implemented inside:

* the protocol package?
* the connection?
* or the broker?

There is no universally correct answer.

Consider the responsibilities of each layer before writing any code.

---

## Exercise 4

Count how many active connections the broker currently has.

When a client disconnects, decrease the counter.

Example output:

```text
Active Connections: 5
```

This exercise prepares us for later chapters, where the broker will manage hundreds or even thousands of concurrent clients.

---

# Deep Dive — How Kafka Does It

Our protocol currently looks like this:

```text
+----------------------+
| Length               |
+----------------------+
| Payload              |
+----------------------+
```

Kafka follows the same general idea but uses a richer request format.

```text
+----------------------+
| Length               |
+----------------------+
| Request Header       |
|----------------------|
| API Key              |
| API Version          |
| Correlation ID       |
| Client ID            |
+----------------------+
| Request Body         |
+----------------------+
```

Notice something interesting.

Kafka still begins with a length field.

The difference is simply that Kafka places additional metadata between the length and the request body.

In other words, **Kafka's protocol is an evolution of the exact framing mechanism you implemented in this chapter.**

---

# Summary

Congratulations.

By completing this chapter, you have learned:

* how TCP servers work in Go;
* why TCP is stream-oriented rather than message-oriented;
* why framing protocols are necessary;
* how to encode and decode binary frames;
* how to accept concurrent TCP connections using goroutines;
* how to structure a networking project using clear package boundaries.

Although the broker currently does very little, it already contains the foundation that every distributed messaging system requires.

---

# What's Next?

We now have a broker that speaks TCP and frames its bytes correctly — but we've been treating `net.Conn`, goroutines, and `io.ReadFull()` as black boxes that "just work."

Before adding any new feature, **Chapter 2** pauses to open those black boxes: why Kafka is a log rather than a queue in the first place, where the bytes actually sit while they travel through the kernel, why a goroutine-per-connection model scales to thousands of clients without thousands of threads, and how to test, benchmark, and inspect a binary protocol from the command line with tools like `nc` and `tcpdump`.

None of that changes the broker's behavior — it changes how confidently you can reason about it.

Then, in **Chapter 3**, we introduce our **first real protocol**. Instead of sending arbitrary payloads, every request will contain a structured header describing:

* which API is being called,
* which protocol version is being used,
* and how the broker should interpret the request.

By the end of Chapter 3, our broker will no longer receive anonymous byte streams. It will understand its **first network protocol**, laying the groundwork for implementing `Produce`, `Fetch`, and eventually a Kafka-compatible request pipeline.

---

