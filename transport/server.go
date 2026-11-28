// Package transport runs a node.Host over TCP. One listener accepts both
// node-to-node connections and client connections; the first frame on a
// connection (a Hello envelope) says which it is.
//
// All Host calls happen on one goroutine. Network goroutines only decode
// frames and hand them to that goroutine through a channel. The loop takes
// every input that is already waiting, feeds it to the Host, and then
// calls Process once, so many proposals share one fsync.
package transport

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/integral0909/halyard/node"
	"github.com/integral0909/halyard/wire"
)

// Config configures a server.
type Config struct {
	Node node.Config
	// Listen is the address to listen on. Ignored if Listener is set.
	Listen   string
	Listener net.Listener
	// Tick is the length of one Raft tick.
	Tick time.Duration
	// Logger receives diagnostics; nil uses the standard logger.
	Logger *log.Logger
}

// Server is a running node.
type Server struct {
	cfg    Config
	host   *node.Host
	ln     net.Listener
	inbox  chan func()
	quit   chan struct{}
	done   chan struct{}
	wg     sync.WaitGroup
	logger *log.Logger

	mu    sync.Mutex
	peers map[uint64]*peer
	conns map[net.Conn]bool
}

// Start opens the node's data and starts serving.
func Start(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 10 * time.Millisecond
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.Default()
	}
	s := &Server{
		cfg:    cfg,
		inbox:  make(chan func(), 4096),
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
		logger: logger,
		peers:  map[uint64]*peer{},
		conns:  map[net.Conn]bool{},
	}
	if cfg.Node.Logf == nil {
		cfg.Node.Logf = logger.Printf
	}
	host, err := node.NewHost(cfg.Node, s)
	if err != nil {
		return nil, err
	}
	host.SetBatching(true)
	s.host = host
	ln := cfg.Listener
	if ln == nil {
		ln, err = net.Listen("tcp", cfg.Listen)
		if err != nil {
			host.Close()
			return nil, err
		}
	}
	s.ln = ln
	s.wg.Add(2)
	go s.loop()
	go s.accept()
	return s, nil
}

// Addr returns the listening address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close stops the server and closes the node's storage.
func (s *Server) Close() {
	select {
	case <-s.quit:
		return
	default:
	}
	close(s.quit)
	s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	for _, p := range s.peers {
		p.close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// Do runs fn on the host goroutine and waits for it. It is meant for
// tests and status output.
func (s *Server) Do(fn func(h *node.Host)) error {
	done := make(chan struct{})
	select {
	case s.inbox <- func() { fn(s.host); close(done) }:
	case <-s.quit:
		return errors.New("transport: server closed")
	}
	select {
	case <-done:
		return nil
	case <-s.quit:
		return errors.New("transport: server closed")
	}
}

func (s *Server) loop() {
	defer s.wg.Done()
	defer s.host.Close()
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-s.quit:
			return
		case <-ticker.C:
			s.host.Tick()
		case fn := <-s.inbox:
			fn()
			// Take everything else that is already waiting, then
			// process once.
		drain:
			for i := 0; i < 1024; i++ {
				select {
				case fn := <-s.inbox:
					fn()
				default:
					break drain
				}
			}
			s.host.Process()
		}
	}
}

func (s *Server) submit(fn func()) {
	select {
	case s.inbox <- fn:
	case <-s.quit:
	}
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return
			default:
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			s.logger.Printf("node %d: accept: %v", s.cfg.Node.ID, err)
			return
		}
		s.mu.Lock()
		s.conns[c] = true
		s.mu.Unlock()
		s.wg.Add(1)
		go s.serveConn(c)
	}
}

func (s *Server) forget(c net.Conn) {
	c.Close()
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

func (s *Server) serveConn(c net.Conn) {
	defer s.wg.Done()
	defer s.forget(c)
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	r := bufio.NewReaderSize(c, 64<<10)
	hello, err := wire.ReadFrame(r)
	if err != nil || hello.Kind != wire.KindHello {
		return
	}
	if hello.From != 0 {
		// A peer node: every frame goes to the host.
		for {
			env, err := wire.ReadFrame(r)
			if err != nil {
				return
			}
			s.submit(func() { s.host.HandleEnvelope(env) })
		}
	}
	// A client: requests in, responses out through a writer goroutine.
	out := make(chan *wire.Response, 1024)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		w := bufio.NewWriterSize(c, 64<<10)
		for resp := range out {
			buf := wire.AppendFrame(nil, &wire.Envelope{Kind: wire.KindResponse, From: s.cfg.Node.ID, Resp: resp})
			if _, err := w.Write(buf); err != nil {
				c.Close()
				continue
			}
			if len(out) == 0 {
				if err := w.Flush(); err != nil {
					c.Close()
				}
			}
		}
	}()
	var mu sync.Mutex
	closed := false
	reply := func(resp *wire.Response) {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return
		}
		select {
		case out <- resp:
		default:
			// The client is not reading; drop the response. It will
			// time out and retry.
		}
	}
	for {
		env, err := wire.ReadFrame(r)
		if err != nil || env.Kind != wire.KindRequest {
			break
		}
		req := env.Req
		s.submit(func() { s.host.HandleRequest(req, reply) })
	}
	mu.Lock()
	closed = true
	close(out)
	mu.Unlock()
	<-writerDone
}

// Send implements node.Transport. It never blocks.
func (s *Server) Send(to uint64, env *wire.Envelope) {
	p := s.peer(to)
	if p == nil {
		return
	}
	p.send(wire.AppendFrame(nil, env))
}

func (s *Server) peer(id uint64) *peer {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.quit:
		return nil
	default:
	}
	if p := s.peers[id]; p != nil {
		return p
	}
	addr, ok := s.cfg.Node.Peers[id]
	if !ok {
		return nil
	}
	p := &peer{s: s, id: id, addr: addr, queue: make(chan []byte, 4096), quit: make(chan struct{})}
	s.peers[id] = p
	s.wg.Add(1)
	go p.run()
	return p
}

// peer is an outgoing connection to another node with its own queue. If
// the queue is full, messages are dropped: Raft retransmits.
type peer struct {
	s     *Server
	id    uint64
	addr  string
	queue chan []byte
	quit  chan struct{}
	once  sync.Once
}

func (p *peer) send(frame []byte) {
	select {
	case p.queue <- frame:
	default:
	}
}

func (p *peer) close() { p.once.Do(func() { close(p.quit) }) }

func (p *peer) run() {
	defer p.s.wg.Done()
	backoff := 20 * time.Millisecond
	for {
		select {
		case <-p.quit:
			return
		default:
		}
		c, err := net.DialTimeout("tcp", p.addr, time.Second)
		if err != nil {
			select {
			case <-p.quit:
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Second)
			// Messages queued while the peer is down are stale; drop them.
			p.drain()
			continue
		}
		backoff = 20 * time.Millisecond
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		p.stream(c)
		c.Close()
	}
}

func (p *peer) drain() {
	for {
		select {
		case <-p.queue:
		default:
			return
		}
	}
}

func (p *peer) stream(c net.Conn) {
	w := bufio.NewWriterSize(c, 64<<10)
	if err := wire.WriteFrame(w, &wire.Envelope{Kind: wire.KindHello, From: p.s.cfg.Node.ID}); err != nil {
		return
	}
	if err := w.Flush(); err != nil {
		return
	}
	// Detect a closed connection: peers never send on this connection.
	closed := make(chan struct{})
	go func() {
		buf := make([]byte, 1)
		_, _ = c.Read(buf)
		close(closed)
	}()
	for {
		select {
		case <-p.quit:
			return
		case <-closed:
			return
		case frame := <-p.queue:
			if _, err := w.Write(frame); err != nil {
				return
			}
			if len(p.queue) == 0 {
				if err := w.Flush(); err != nil {
					return
				}
			}
		}
	}
}

// String describes the server.
func (s *Server) String() string { return fmt.Sprintf("node %d at %s", s.cfg.Node.ID, s.Addr()) }
