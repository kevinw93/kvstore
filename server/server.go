// Package server is one storage node.
package server

import (
	"net"

	"kvstore/protocol"
)

type Server struct {
	ln    net.Listener
	store map[string]string
	done  chan struct{}
}

func Start(ln net.Listener) *Server {
	s := &Server{ln: ln, store: map[string]string{}, done: make(chan struct{})}
	go s.acceptLoop()
	return s
}

// Close stops the server and drops its in-memory data, like a crash.
func (s *Server) Close() {
	s.ln.Close()
	<-s.done
}

// acceptLoop serves one connection at a time, so the store needs no lock.
func (s *Server) acceptLoop() {
	defer close(s.done)
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return // listener closed
		}
		s.serveConn(conn)
	}
}

func (s *Server) serveConn(conn net.Conn) {
	defer conn.Close()
	var req protocol.Request
	if err := protocol.Read(conn, &req); err != nil {
		return
	}
	protocol.Write(conn, s.handle(req))
}

func (s *Server) handle(req protocol.Request) protocol.Response {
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
