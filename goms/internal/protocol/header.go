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
		return h, fmt.Errorf("protocal: read api key :%w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &h.APIVersion); err != nil {
		return h, fmt.Errorf("protocal: read api version :%w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &h.CorrelationID); err != nil {
		return h, fmt.Errorf("protocal: read correlaction :%w", err)
	}

	clientID, err := ReadString(r)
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

	return WriteString(w, h.ClientID)
}

type ResponseHeader struct {
	CorrelationID int32
	ErrorCode     int16
}

func ReadResponseHeader(r io.Reader) (ResponseHeader, error) {
	var h ResponseHeader

	if err := binary.Read(r, binary.BigEndian, &h.CorrelationID); err != nil {
		return h, fmt.Errorf("protocol: read correlation id: %w", err)
	}
	if err := binary.Read(r, binary.BigEndian, &h.ErrorCode); err != nil {
		return h, fmt.Errorf("protocol: read error code: %w", err)
	}

	return h, nil
}

func WriteResponseHeader(w io.Writer, h ResponseHeader) error {
	if err := binary.Write(w, binary.BigEndian, h.CorrelationID); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, h.ErrorCode)
}

// ReadString reads a length-prefixed (int16) UTF-8 string, the same shape
// used for RequestHeader.ClientID. Request/response bodies that embed
// strings (e.g. ApiVersions' client software name/version) reuse it too.
func ReadString(r io.Reader) (string, error) {
	var length int16
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return "", err
	}
	if length < 0 {
		return "", fmt.Errorf("protocal: negatic string length %d", length)
	}

	buf := make([]byte, length)

	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

// WriteString writes a length-prefixed (int16) UTF-8 string.
func WriteString(w io.Writer, s string) error {
	if err := binary.Write(w, binary.BigEndian, int16(len(s))); err != nil {
		return err
	}

	_, err := w.Write([]byte(s))
	return err
}
