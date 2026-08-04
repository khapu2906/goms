package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log"

	"github.com/khapu2906/goms/internal/protocol"
)

func PingHandler(body []byte) ([]byte, error) {
	return body, nil
}

func EchoHandler(body []byte) ([]byte, error) {
	return bytes.ToUpper(body), nil
}

type apiVersion struct {
	APIKey     int16
	MinVersion int16
	MaxVersion int16
}

var supportedAPIs = []apiVersion{
	{
		APIKey: protocol.APIKeyPing, MinVersion: 0, MaxVersion: 0,
	},
	{
		APIKey: protocol.APIKeyAPIVersions, MinVersion: 0, MaxVersion: 0,
	},
	{
		APIKey: protocol.APIKeyEcho, MinVersion: 0, MaxVersion: 0,
	},
}

// APIVersionsRequest is the body a client sends alongside an ApiVersions
// request (real Kafka carries this from v3 onward) so the broker can log
// which client implementation/version it's talking to.
type APIVersionsRequest struct {
	ClientSoftwareName    string
	ClientSoftwareVersion string
}

func ParseAPIVersionsRequest(body []byte) (APIVersionsRequest, error) {
	r := bytes.NewReader(body)

	name, err := protocol.ReadString(r)
	if err != nil {
		return APIVersionsRequest{}, fmt.Errorf("broker: read client software name: %w", err)
	}

	version, err := protocol.ReadString(r)
	if err != nil {
		return APIVersionsRequest{}, fmt.Errorf("broker: read client software version: %w", err)
	}

	return APIVersionsRequest{ClientSoftwareName: name, ClientSoftwareVersion: version}, nil
}

func APIVersionsHandler(body []byte) ([]byte, error) {
	if req, err := ParseAPIVersionsRequest(body); err != nil {
		log.Printf("apiversions: client sent no software name/version: %v", err)
	} else {
		log.Printf("apiversions: client software %s/%s", req.ClientSoftwareName, req.ClientSoftwareVersion)
	}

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
