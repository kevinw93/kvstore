// Package server is one storage node.
package server

import (
	"net"
	"sync"

	"kvstore/protocol"
	"kvstore/ring"
)

type Config struct {
	Self   string   // this node's address, as it appears in Nodes
	Nodes  []string // every node in the cluster
	VNodes int      // virtual nodes per physical node
}

type Server struct {
	cfg  Config
	ring *ring.Ring
	ln   net.Listener

	mu    sync.Mutex
	store map[string]string
	conns map[net.Conn]bool

	wg sync.WaitGroup
}

func Start(ln net.Listener, cfg Config) *Server {
	s := &Server{
		cfg:   cfg,
		ring:  ring.New(cfg.VNodes, cfg.Nodes...),
		ln:    ln,
		store: map[string]string{},
		conns: map[net.Conn]bool{},
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s
}

// Close stops the server and drops its in-memory data, like a crash.
func (s *Server) Close() {
	s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return // listener closed
		}
		s.mu.Lock()
		s.conns[conn] = true
		s.mu.Unlock()
		s.wg.Add(1)
		go s.serveConn(conn)
	}
}

// serveConn answers requests on one connection until the client hangs up.
// Each connection gets its own goroutine, so a slow client doesn't block
// the others.
func (s *Server) serveConn(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
	}()
	for {
		var req protocol.Request
		if err := protocol.Read(conn, &req); err != nil {
			return
		}
		if err := protocol.Write(conn, s.handle(req)); err != nil {
			return
		}
	}
}

func (s *Server) handle(req protocol.Request) protocol.Response {
	if owner := s.ring.Owners(req.Key, 1)[0]; owner != s.cfg.Self {
		return protocol.Response{Err: "not the primary for this key, send to " + owner}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch req.Op {
	case protocol.OpGet:
		v, ok := s.store[req.Key]
		return protocol.Response{Found: ok, Value: v}
	case protocol.OpPut:
		s.store[req.Key] = req.Value
		return protocol.Response{}
	}
	return protocol.Response{Err: "unknown op " + string(req.Op)}
}
