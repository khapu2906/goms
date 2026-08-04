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
	dispatcher.Register(protocol.APIKeyEcho, broker.EchoHandler)
	dispatcher.Register(protocol.APIKeyAPIVersions, broker.APIVersionsHandler)

	if err := network.Listen(":9092", dispatcher.Dispatch); err != nil {
		log.Fatal(err)
	}
}
