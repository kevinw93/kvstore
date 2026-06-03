// Package protocol defines the messages nodes exchange and how they are
// framed on a TCP stream. Each message is a 4-byte big-endian length
// followed by that many bytes of JSON.
package protocol

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
)

// MaxMessageSize stops a corrupt or hostile length prefix from making us
// allocate gigabytes.
const MaxMessageSize = 1 << 20

type Op string

const (
	OpGet Op = "GET"
	OpPut Op = "PUT"
)

type Request struct {
	Op    Op
	Key   string
	Value string
}

type Response struct {
	Found bool
	Value string
	Err   string
}

func Write(w io.Writer, msg any) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if len(body) > MaxMessageSize {
		return fmt.Errorf("protocol: message is %d bytes, limit %d", len(body), MaxMessageSize)
	}
	frame := make([]byte, 4, 4+len(body))
	binary.BigEndian.PutUint32(frame, uint32(len(body)))
	_, err = w.Write(append(frame, body...))
	return err
}

func Read(r io.Reader, msg any) error {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n > MaxMessageSize {
		return fmt.Errorf("protocol: message is %d bytes, limit %d", n, MaxMessageSize)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return err
	}
	return json.Unmarshal(body, msg)
}
