package server

import (
	"bufio"
	"context"
	"errors"
	"log"
	"net"
	"strings"
	"time"

	"proxy_pool/pool"
)

type ProxyServer struct {
	ListenAddr        string
	Username          string
	Password          string
	Router            Router
	Pool              *pool.Manager
	RetryOnFailure    bool
	MaxAttempts       int
	MaxTunnelDuration time.Duration
	Logger            *log.Logger

	poolUpdateMetrics *poolUpdateMetrics
}

func (s *ProxyServer) Serve(ctx context.Context) error {
	if s == nil {
		return errors.New("nil server")
	}
	if s.ListenAddr == "" {
		s.ListenAddr = "127.0.0.1:7890"
	}
	if s.MaxAttempts <= 0 {
		s.MaxAttempts = 3
	}
	if s.Logger == nil {
		s.Logger = log.Default()
	}
	if s.poolUpdateMetrics == nil {
		s.poolUpdateMetrics = &poolUpdateMetrics{}
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.ListenAddr)
	if err != nil {
		return err
	}
	defer func() { _ = ln.Close() }()

	s.Logger.Printf("proxy listening on %s", s.ListenAddr)
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			s.Logger.Printf("accept error: %v", err)
			continue
		}
		go s.handleConn(ctx, conn)
	}
}

func (s *ProxyServer) handleConn(ctx context.Context, conn net.Conn) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))

	br := bufio.NewReader(conn)
	b, err := br.Peek(1)
	if err != nil {
		return
	}
	_ = conn.SetDeadline(time.Time{})

	if b[0] == 0x05 {
		s.handleSOCKS5(ctx, conn, br)
		return
	}
	s.handleHTTP(ctx, conn, br)
}

func (s *ProxyServer) decide(host string) (Decision, error) {
	host = strings.TrimSpace(host)
	host = strings.TrimSuffix(host, ".")
	return s.Router.Decide(host)
}
