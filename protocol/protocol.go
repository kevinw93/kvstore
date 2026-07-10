// Package protocol defines the messages nodes exchange and how they are
// framed on a TCP stream. Each message is a 4-byte big-endian length
// followed by that many bytes of JSON.
package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// MaxMessageSize stops a corrupt or hostile length prefix from making us
// allocate gigabytes.
const MaxMessageSize = 1 << 20

type Op string

const (
	OpGet       Op = "GET"
	OpPut       Op = "PUT"       // client to primary
	OpReplicate Op = "REPLICATE" // primary to replica, and read repair
)

// Version orders writes for last-writer-wins. Lamport timestamps can tie
// across nodes, so the writing node's address breaks ties. That makes the
// order total, and every replica picks the same winner.
type Version struct {
	Lamport uint64
	Node    string
}

func (v Version) Newer(o Version) bool {
	if v.Lamport != o.Lamport {
		return v.Lamport > o.Lamport
	}
	return v.Node > o.Node
}

type Request struct {
	Op      Op
	Key     string
	Value   string
	Version Version // REPLICATE only
}

type Response struct {
	Found   bool
	Value   string
	Version Version
	Err     string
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

// Call sends one request on a new connection. A server-side failure comes
// back as an error too.
func Call(addr string, req Request, timeout time.Duration) (Response, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return Response{}, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))
	if err := Write(conn, req); err != nil {
		return Response{}, err
	}
	var resp Response
	if err := Read(conn, &resp); err != nil {
		return Response{}, err
	}
	if resp.Err != "" {
		return resp, errors.New(resp.Err)
	}
	return resp, nil
}
