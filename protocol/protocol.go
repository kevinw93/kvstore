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
	"sync"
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

	// Membership changes run in two phases so no node pushes a key to a
	// peer that doesn't yet know it owns it.
	OpMembers    Op = "MEMBERS"     // read the current node list
	OpSetMembers Op = "SET_MEMBERS" // phase 1: switch to a new node list
	OpTransfer   Op = "TRANSFER"    // phase 2: push keys to their new owners
)

// ErrWrongNode means the node doesn't own the key under its current
// membership. The client's view is stale and should be refreshed.
var ErrWrongNode = errors.New("this node doesn't own the key")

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
	Version Version  // REPLICATE only
	Nodes   []string // SET_MEMBERS only
}

type Response struct {
	Found    bool
	Value    string
	Version  Version
	Nodes    []string // MEMBERS
	Transfer TransferStats
	Err      string
}

// TransferStats counts each key once, at the node that was its primary
// before the change.
type TransferStats struct {
	Keys      int // keys this node was primary for
	Reowned   int // of those, keys that gained at least one new owner
	NewCopies int // copies sent to new owners
	Dropped   int // keys this node no longer owns and deleted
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

// Pool reuses connections, since a new one per request quickly exhausts
// the machine's ephemeral ports under load.
type Pool struct {
	timeout time.Duration
	mu      sync.Mutex
	idle    map[string][]net.Conn
}

const maxIdle = 16 // per address

func NewPool(timeout time.Duration) *Pool {
	return &Pool{timeout: timeout, idle: map[string][]net.Conn{}}
}

// Call turns a server-side failure into an error too.
//
// If a reused connection fails, Call retries once on a fresh one, because
// the peer may have restarted since the connection was opened. Every
// request is safe to repeat: GET and REPLICATE are idempotent, and a
// repeated PUT just writes the same value again under a newer version.
func (p *Pool) Call(addr string, req Request) (Response, error) {
	conn, reused, err := p.get(addr)
	if err != nil {
		return Response{}, err
	}
	resp, err := p.roundTrip(conn, req)
	if err != nil && reused {
		conn.Close()
		if conn, err = p.dial(addr); err != nil {
			return Response{}, err
		}
		resp, err = p.roundTrip(conn, req)
	}
	if err != nil {
		conn.Close()
		return Response{}, err
	}
	p.put(addr, conn)
	switch resp.Err {
	case "":
		return resp, nil
	case ErrWrongNode.Error():
		return resp, ErrWrongNode
	}
	return resp, errors.New(resp.Err)
}

func (p *Pool) roundTrip(conn net.Conn, req Request) (Response, error) {
	conn.SetDeadline(time.Now().Add(p.timeout))
	if err := Write(conn, req); err != nil {
		return Response{}, err
	}
	var resp Response
	err := Read(conn, &resp)
	return resp, err
}

func (p *Pool) dial(addr string) (net.Conn, error) {
	return net.DialTimeout("tcp", addr, p.timeout)
}

func (p *Pool) get(addr string) (conn net.Conn, reused bool, err error) {
	p.mu.Lock()
	if conns := p.idle[addr]; len(conns) > 0 {
		conn = conns[len(conns)-1]
		p.idle[addr] = conns[:len(conns)-1]
		p.mu.Unlock()
		return conn, true, nil
	}
	p.mu.Unlock()
	conn, err = p.dial(addr)
	return conn, false, err
}

func (p *Pool) put(addr string, conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.idle[addr]) >= maxIdle {
		conn.Close()
		return
	}
	p.idle[addr] = append(p.idle[addr], conn)
}

func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conns := range p.idle {
		for _, c := range conns {
			c.Close()
		}
	}
}
