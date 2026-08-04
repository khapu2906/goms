package network

import (
	"errors"
	"io"
	"log"
	"net"

	"github.com/khapu2906/goms/internal/protocol"
)

type Handler func(frame []byte) ([]byte, error)

type Connection struct {
	conn    net.Conn
	handler Handler
}

func NewConnection(conn net.Conn, handler Handler) *Connection {
	return &Connection{
		conn:    conn,
		handler: handler,
	}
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
