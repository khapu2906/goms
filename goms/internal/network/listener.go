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

	log.Printf("Broker listening on  %s", addr)

	for {

		conn, err := listener.Accept()
		if err != nil {
			log.Println(err)
			continue
		}

		go NewConnection(conn, handler).Handle()
	}
	
}