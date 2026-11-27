// Package server is one storage node.
//
// The primary for a key (first owner on the ring) stamps each PUT with a
// Lamport version, stores it, and forwards it to the other owners. It
// replies once a majority of owners, itself included, have the write.
// Replicas keep whichever version is newest, so retries and repairs arriving
// late or out of order can't roll a value back.
//
// Membership can change at runtime in two phases. SET_MEMBERS swaps in a new
// ring on every node. TRANSFER then sends each key to any owner it gained and
// deletes keys the node no longer owns.
package server

import (
	"net"
	"slices"
	"sync"
	"time"

	"kvstore/clock"
	"kvstore/protocol"
	"kvstore/ring"
)

type Config struct {
	Self     string   // this node's address, as it appears in Nodes
	Nodes    []string // every node in the cluster at startup
	Replicas int      // copies of each key, the primary included
	VNodes   int      // virtual nodes per physical node
	Timeout  time.Duration
}

type entry struct {
	value   string
	version protocol.Version
}

type Server struct {
	cfg   Config
	clock clock.Lamport
	peers *protocol.Pool
	ln    net.Listener

	mu    sync.Mutex
	nodes []string
	ring  *ring.Ring
	prev  *ring.Ring // ring before the last SET_MEMBERS, used by TRANSFER
	store map[string]entry
	conns map[net.Conn]bool

	wg sync.WaitGroup
}

func Start(ln net.Listener, cfg Config) *Server {
	s := &Server{
		cfg:   cfg,
		nodes: cfg.Nodes,
		ring:  ring.New(cfg.VNodes, cfg.Nodes...),
		peers: protocol.NewPool(cfg.Timeout),
		ln:    ln,
		store: map[string]entry{},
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
	s.peers.Close()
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

var wrongNode = protocol.Response{Err: protocol.ErrWrongNode.Error()}

func (s *Server) owners(key string) []string {
	s.mu.Lock()
	r := s.ring
	s.mu.Unlock()
	return r.Owners(key, s.cfg.Replicas)
}

func (s *Server) handle(req protocol.Request) protocol.Response {
	switch req.Op {
	case protocol.OpGet:
		if !slices.Contains(s.owners(req.Key), s.cfg.Self) {
			return wrongNode
		}
		s.mu.Lock()
		e, ok := s.store[req.Key]
		s.mu.Unlock()
		return protocol.Response{Found: ok, Value: e.value, Version: e.version}
	case protocol.OpPut:
		return s.put(req.Key, req.Value)
	case protocol.OpReplicate:
		// Refusing keys we don't own keeps a stale client's read repair from
		// planting copies nobody will ever read or clean up.
		if !slices.Contains(s.owners(req.Key), s.cfg.Self) {
			return wrongNode
		}
		s.clock.Observe(req.Version.Lamport)
		return protocol.Response{Version: s.apply(req.Key, req.Value, req.Version)}
	case protocol.OpMembers:
		s.mu.Lock()
		defer s.mu.Unlock()
		return protocol.Response{Nodes: s.nodes}
	case protocol.OpSetMembers:
		s.mu.Lock()
		defer s.mu.Unlock()
		s.prev, s.ring, s.nodes = s.ring, ring.New(s.cfg.VNodes, req.Nodes...), req.Nodes
		return protocol.Response{}
	case protocol.OpTransfer:
		return protocol.Response{Transfer: s.transfer()}
	}
	return protocol.Response{Err: "unknown op " + string(req.Op)}
}

// transfer sends each key to the owners it gained in the last membership
// change, then deletes keys this node no longer owns. Every old holder sends
// its copy, so one slow or failed send doesn't strand a key, and last-writer-
// wins makes the duplicates harmless. A key is only deleted once all of this
// node's sends for it succeeded.
func (s *Server) transfer() protocol.TransferStats {
	s.mu.Lock()
	prev, cur := s.prev, s.ring
	held := make(map[string]entry, len(s.store))
	for k, e := range s.store {
		held[k] = e
	}
	s.mu.Unlock()

	var st protocol.TransferStats
	if prev == nil {
		return st
	}
	for key, e := range held {
		before := prev.Owners(key, s.cfg.Replicas)
		after := cur.Owners(key, s.cfg.Replicas)
		sent := true
		gained := 0
		for _, addr := range after {
			if slices.Contains(before, addr) {
				continue
			}
			gained++
			req := protocol.Request{Op: protocol.OpReplicate, Key: key, Value: e.value, Version: e.version}
			if _, err := s.peers.Call(addr, req); err != nil {
				sent = false
			}
		}
		if before[0] == s.cfg.Self {
			st.Keys++
			if gained > 0 {
				st.Reowned++
				st.NewCopies += gained
			}
		}
		if sent && !slices.Contains(after, s.cfg.Self) {
			s.mu.Lock()
			delete(s.store, key)
			s.mu.Unlock()
			st.Dropped++
		}
	}
	return st
}

// apply keeps the newer of the stored and incoming versions and returns
// the one it kept.
func (s *Server) apply(key, value string, v protocol.Version) protocol.Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.store[key]; ok && !v.Newer(cur.version) {
		return cur.version
	}
	s.store[key] = entry{value: value, version: v}
	return v
}

func (s *Server) put(key, value string) protocol.Response {
	owners := s.owners(key)
	if owners[0] != s.cfg.Self {
		return wrongNode
	}

	v := protocol.Version{Lamport: s.clock.Tick(), Node: s.cfg.Self}
	s.apply(key, value, v)

	// The buffer lets late replies finish after we've stopped waiting.
	acks := make(chan protocol.Version, len(owners)-1)
	for _, addr := range owners[1:] {
		go func(addr string) {
			req := protocol.Request{Op: protocol.OpReplicate, Key: key, Value: value, Version: v}
			resp, _ := s.peers.Call(addr, req)
			acks <- resp.Version // zero, so no ack, if the call failed
		}(addr)
	}

	need := len(owners)/2 + 1
	got := 1 // our own copy
	stale := false
	for range owners[1:] {
		if got >= need {
			break
		}
		switch kept := <-acks; {
		case kept == v:
			got++
		case kept.Newer(v):
			// Our clock is behind, most likely because we restarted and lost
			// it. Catch up so a retry gets a version that wins.
			s.clock.Observe(kept.Lamport)
			stale = true
		}
	}
	switch {
	case got >= need:
		return protocol.Response{Version: v}
	case stale:
		return protocol.Response{Err: "replicas hold a newer version, retry the write"}
	default:
		// The write still sits on the nodes that got it. A later read may
		// return it and spread it with read repair.
		return protocol.Response{Err: "write quorum not reached"}
	}
}
