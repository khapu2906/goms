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

	conn, err := net.Dial("tcp", ":9092")
	if err != nil {
		log.Fatal(err)
	}

	defer conn.Close()

	messages := []string{
		"Hello GoMS!",
		"How are you?",
		"Kafka is awesome!",
	}

	for i, msg := range messages {
		correlationID := int32(i + 1)

		if err := sendRequest(conn, protocol.APIKeyPing, correlationID, []byte(msg)); err != nil {
			log.Fatal(err)
		}

		header, body, err := readResponse(conn)

		if err != nil {
			log.Fatal(err)
		}

		fmt.Printf("[Correlation %d] Ping replied %s\n", header.CorrelationID, body)
	}

	var apiVersionsBody bytes.Buffer
	if err := protocol.WriteString(&apiVersionsBody, "goms-client"); err != nil {
		log.Fatal(err)
	}
	if err := protocol.WriteString(&apiVersionsBody, "0.1.0"); err != nil {
		log.Fatal(err)
	}

	if err := sendRequest(conn, protocol.APIKeyAPIVersions, 100, apiVersionsBody.Bytes()); err != nil {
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

	var numberAPIs int16
	if err := binary.Read(r, binary.BigEndian, &numberAPIs); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("[correlation %d] Broker supports %d API(s): \n", correlationID, numberAPIs)

	for i := int16(0); i < numberAPIs; i++ {
		var apiKey, minVersion, maxVersion int16
		binary.Read(r, binary.BigEndian, &apiKey)
		binary.Read(r, binary.BigEndian, &minVersion)
		binary.Read(r, binary.BigEndian, &maxVersion)

		fmt.Printf(" api_key= %d versions=[%d, %d]\n", apiKey, minVersion, maxVersion)
	}
}
