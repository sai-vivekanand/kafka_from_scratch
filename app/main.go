package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"

	"github.com/codecrafters-io/kafka-starter-go/app/handlers"
	"github.com/codecrafters-io/kafka-starter-go/app/requests"
)

func recvRequest(conn net.Conn) (requests.Request, error) {
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, sizeBuf); err != nil {
		return nil, err
	}
	messageSize := binary.BigEndian.Uint32(sizeBuf)
	data := make([]byte, messageSize)
	if _, err := io.ReadFull(conn, data); err != nil {
		return nil, err
	}
	return requests.ReadRequest(bytes.NewReader(data))
}

func sendResponse(conn net.Conn, encoded []byte) error {
	size := make([]byte, 4)
	binary.BigEndian.PutUint32(size, uint32(len(encoded)))
	if _, err := conn.Write(size); err != nil {
		return err
	}
	_, err := conn.Write(encoded)
	return err
}

func handleConnection(conn net.Conn) {
	defer conn.Close()
	for {
		req, err := recvRequest(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				log.Printf("recv error: %v", err)
			}
			return
		}
		resp, err := handlers.HandleRequest(req)
		if err != nil {
			log.Printf("handle error: %v", err)
			return
		}
		if err := sendResponse(conn, resp.Encode()); err != nil {
			log.Printf("send error: %v", err)
			return
		}
	}
}

func main() {
	ln, err := net.Listen("tcp", "localhost:9092")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()
	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept error: %v", err)
			continue
		}
		go handleConnection(conn)
	}
}
