package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"proxy_pool/pool"
)

func (s *ProxyServer) dialTunnel(ctx context.Context, host, port string, decision Decision) (net.Conn, int64, error) {
	if strings.EqualFold(decision.Action, "direct") {
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(host, port))
		return c, 0, err
	}

	attempts := s.MaxAttempts
	if !s.RetryOnFailure {
		attempts = 1
	}
	exclude := make(map[int64]struct{})
	var lastErr error
	for i := 0; i < attempts; i++ {
		p, remainingEligible, err := s.selectProxy(ctx, decision, exclude)
		if err != nil {
			if lastErr != nil && (errors.Is(err, pool.ErrNoAvailableProxies) || errors.Is(err, pool.ErrNoLowLatencyProxies)) {
				break
			}
			if lastErr != nil {
				return nil, 0, errors.Join(err, lastErr)
			}
			return nil, 0, err
		}
		remainingAttempts := attempts - i
		if remainingEligible > 0 && remainingEligible < remainingAttempts {
			attempts = i + remainingEligible
		}
		exclude[p.ID] = struct{}{}
		if err := s.markProxyUsed(ctx, p.ID); err != nil {
			s.logPoolUpdateErr("mark used", err)
		}

		start := time.Now()
		var conn net.Conn
		switch p.Type {
		case "http":
			conn, err = dialViaHTTPConnect(ctx, net.JoinHostPort(p.IP, fmt.Sprintf("%d", p.Port)), host, port)
		case "socks5":
			conn, err = dialViaSOCKS5(ctx, net.JoinHostPort(p.IP, fmt.Sprintf("%d", p.Port)), host, port)
		default:
			err = fmt.Errorf("unsupported proxy type: %q", p.Type)
		}
		latency := time.Since(start)
		now := time.Now()
		if err != nil {
			lastErr = err
			if err := s.recordProxyFailure(ctx, p.ID, latency, now); err != nil {
				s.logPoolUpdateErr("record failure", err)
			}
			continue
		}
		if err := s.recordProxySuccess(ctx, p.ID, latency, now); err != nil {
			s.logPoolUpdateErr("record success", err)
		}
		return conn, p.ID, nil
	}
	if lastErr == nil {
		lastErr = errors.New("tunnel failed")
	}
	return nil, 0, lastErr
}

func dialViaHTTPConnect(ctx context.Context, proxyAddr, host, port string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, err
	}
	setDeadlineFromContext(conn, ctx)

	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)

	if _, err := fmt.Fprintf(bw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\n\r\n", net.JoinHostPort(host, port), host); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := bw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	code, err := readHTTPStatus(br)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if code/100 != 2 {
		_ = conn.Close()
		return nil, fmt.Errorf("upstream http connect failed: status=%d", code)
	}
	if err := drainHTTPHeaders(br); err != nil {
		_ = conn.Close()
		return nil, err
	}

	// Preserve any bytes already buffered after CONNECT.
	return &bufferedConn{Conn: conn, r: br}, nil
}

func readHTTPStatus(br *bufio.Reader) (int, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return 0, err
	}
	parts := strings.SplitN(strings.TrimSpace(line), " ", 3)
	if len(parts) < 2 {
		return 0, fmt.Errorf("bad status line: %q", strings.TrimSpace(line))
	}
	code, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, err
	}
	return code, nil
}

func drainHTTPHeaders(br *bufio.Reader) error {
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" {
			return nil
		}
	}
}

func dialViaSOCKS5(ctx context.Context, proxyAddr, host, port string) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, err
	}
	setDeadlineFromContext(conn, ctx)
	if err := socks5NoAuth(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := socks5Connect(conn, host, port); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func socks5NoAuth(conn net.Conn) error {
	_, err := conn.Write([]byte{0x05, 0x01, 0x00})
	if err != nil {
		return err
	}
	var resp [2]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		return err
	}
	if resp[0] != 0x05 || resp[1] != 0x00 {
		return fmt.Errorf("socks5 no-auth refused: %x %x", resp[0], resp[1])
	}
	return nil
}

func socks5Connect(conn net.Conn, host, port string) error {
	pn, err := strconv.Atoi(port)
	if err != nil || pn <= 0 || pn > 65535 {
		return fmt.Errorf("invalid port: %q", port)
	}
	hb := []byte(host)
	if len(hb) > 255 {
		return errors.New("host too long for socks5 domain")
	}

	req := make([]byte, 0, 7+len(hb))
	req = append(req, 0x05, 0x01, 0x00, 0x03, byte(len(hb)))
	req = append(req, hb...)
	req = append(req, byte(pn>>8), byte(pn))
	if _, err := conn.Write(req); err != nil {
		return err
	}

	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return err
	}
	if hdr[0] != 0x05 {
		return fmt.Errorf("socks5 bad ver: %x", hdr[0])
	}
	if hdr[1] != 0x00 {
		return fmt.Errorf("socks5 connect rep=%x", hdr[1])
	}
	var addrLen int
	switch hdr[3] {
	case 0x01:
		addrLen = 4
	case 0x04:
		addrLen = 16
	case 0x03:
		var l [1]byte
		if _, err := io.ReadFull(conn, l[:]); err != nil {
			return err
		}
		addrLen = int(l[0])
	default:
		return fmt.Errorf("socks5 atyp=%x", hdr[3])
	}
	if addrLen > 0 {
		buf := make([]byte, addrLen)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return err
		}
	}
	var portBuf [2]byte
	if _, err := io.ReadFull(conn, portBuf[:]); err != nil {
		return err
	}
	return nil
}

func setDeadlineFromContext(conn net.Conn, ctx context.Context) {
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
}
