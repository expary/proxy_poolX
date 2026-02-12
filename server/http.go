package server

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"proxy_pool/db"
	"proxy_pool/pool"
)

func (s *ProxyServer) handleHTTP(ctx context.Context, conn net.Conn, br *bufio.Reader) {
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	defer func() {
		if req.Body != nil {
			_ = req.Body.Close()
		}
	}()

	if !s.httpAuthorized(req) {
		_ = writeHTTP407(conn)
		return
	}

	if req.Method == http.MethodConnect {
		s.handleHTTPConnect(ctx, conn, br, req)
		return
	}

	if err := s.handleHTTPForward(ctx, conn, req); err != nil {
		_ = writeHTTP502(conn, err)
		return
	}
}

func (s *ProxyServer) handleHTTPConnect(ctx context.Context, clientConn net.Conn, br *bufio.Reader, req *http.Request) {
	target := strings.TrimSpace(req.Host)
	host, port := splitHostPortDefault(target, "443")

	decision, err := s.decide(host)
	if err != nil {
		_ = writeHTTP502(clientConn, err)
		return
	}

	upConn, _, err := s.dialTunnel(ctx, host, port, decision)
	if err != nil {
		_ = writeHTTP502(clientConn, err)
		return
	}
	defer func() { _ = upConn.Close() }()

	if s.MaxTunnelDuration > 0 {
		dl := time.Now().Add(s.MaxTunnelDuration)
		_ = clientConn.SetDeadline(dl)
		_ = upConn.SetDeadline(dl)
	}

	_, _ = io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")

	cbc := &bufferedConn{Conn: clientConn, r: br}
	bidirectionalCopy(cbc, upConn)
}

func (s *ProxyServer) handleHTTPForward(ctx context.Context, clientConn net.Conn, req *http.Request) error {
	stripHopByHop(req.Header)
	req.Header.Del("Proxy-Authorization")
	req.Header.Del("Proxy-Connection")

	scheme, host, port, err := normalizeRequestTarget(req)
	if err != nil {
		return err
	}

	decision, err := s.decide(host)
	if err != nil {
		return err
	}
	if strings.EqualFold(decision.Action, "direct") {
		return s.forwardDirect(ctx, clientConn, req, host, port)
	}
	return s.forwardViaPool(ctx, clientConn, req, scheme, host, port, decision)
}

func (s *ProxyServer) forwardDirect(ctx context.Context, clientConn net.Conn, req *http.Request, host, port string) error {
	upConn, err := (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return err
	}
	defer func() { _ = upConn.Close() }()
	_ = upConn.SetDeadline(time.Now().Add(30 * time.Second))

	req2 := cloneRequestForWrite(req)
	req2.URL.Scheme = "http"
	req2.URL.Host = net.JoinHostPort(host, port)
	req2.RequestURI = ""
	if req2.Host == "" {
		req2.Host = host
	}
	if req2.URL.Path == "" {
		req2.URL.Path = "/"
	}
	req2.Header.Set("Connection", "close")
	if err := req2.Write(upConn); err != nil {
		return err
	}

	resp, err := http.ReadResponse(bufio.NewReader(upConn), req2)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	stripHopByHop(resp.Header)
	resp.Header.Set("Connection", "close")
	resp.Close = true
	return resp.Write(clientConn)
}

func (s *ProxyServer) forwardViaPool(ctx context.Context, clientConn net.Conn, req *http.Request, scheme, host, port string, decision Decision) error {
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
				return errors.Join(err, lastErr)
			}
			return err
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
		var upConn net.Conn
		switch p.Type {
		case "http":
			upConn, err = (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(p.IP, fmt.Sprintf("%d", p.Port)))
			if err == nil {
				err = forwardViaHTTPUpstream(upConn, clientConn, req, scheme, host, port)
			}
		case "socks5":
			upConn, err = dialViaSOCKS5(ctx, net.JoinHostPort(p.IP, fmt.Sprintf("%d", p.Port)), host, port)
			if err == nil {
				err = forwardViaDirectConn(upConn, clientConn, req, host, port)
			}
		default:
			err = fmt.Errorf("unsupported proxy type: %q", p.Type)
		}
		if upConn != nil {
			_ = upConn.Close()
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
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("upstream failed")
	}
	return lastErr
}

func forwardViaHTTPUpstream(upConn net.Conn, clientConn net.Conn, req *http.Request, scheme, host, port string) error {
	defer func() { _ = upConn.Close() }()
	br := bufio.NewReader(upConn)

	req2 := cloneRequestForWrite(req)
	req2.RequestURI = ""
	if scheme == "" {
		scheme = "http"
	}
	req2.URL.Scheme = scheme
	req2.URL.Host = net.JoinHostPort(host, port)
	if req2.Host == "" {
		req2.Host = host
	}
	if req2.URL.Path == "" {
		req2.URL.Path = "/"
	}
	req2.Header.Set("Connection", "close")
	if err := req2.WriteProxy(upConn); err != nil {
		return err
	}

	resp, err := http.ReadResponse(br, req2)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	stripHopByHop(resp.Header)
	resp.Header.Set("Connection", "close")
	resp.Close = true
	return resp.Write(clientConn)
}

func forwardViaDirectConn(upConn net.Conn, clientConn net.Conn, req *http.Request, host, port string) error {
	defer func() { _ = upConn.Close() }()
	return forwardViaRawConn(upConn, clientConn, req, host, port)
}

func forwardViaRawConn(upConn net.Conn, clientConn net.Conn, req *http.Request, host, port string) error {
	req2 := cloneRequestForWrite(req)
	req2.RequestURI = ""
	req2.URL.Scheme = "http"
	req2.URL.Host = net.JoinHostPort(host, port)
	if req2.Host == "" {
		req2.Host = host
	}
	if req2.URL.Path == "" {
		req2.URL.Path = "/"
	}
	req2.Header.Set("Connection", "close")
	if err := req2.Write(upConn); err != nil {
		return err
	}
	resp, err := http.ReadResponse(bufio.NewReader(upConn), req2)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	stripHopByHop(resp.Header)
	resp.Header.Set("Connection", "close")
	resp.Close = true
	return resp.Write(clientConn)
}

func (s *ProxyServer) selectProxy(ctx context.Context, decision Decision, exclude map[int64]struct{}) (db.Proxy, int, error) {
	opt := pool.SelectOptions{
		ProxyType: decision.ProxyType,
		Strategy:  decision.Strategy,
	}
	return s.Pool.SelectExcludingEx(ctx, opt, exclude)
}

func cloneRequestForWrite(req *http.Request) *http.Request {
	req2 := req.Clone(req.Context())
	if req.Body != nil {
		req2.Body = req.Body
	}
	return req2
}

func normalizeRequestTarget(req *http.Request) (scheme, host, port string, err error) {
	if req.URL == nil {
		return "", "", "", errors.New("missing url")
	}
	scheme = strings.ToLower(strings.TrimSpace(req.URL.Scheme))
	if scheme == "" {
		scheme = "http"
	}

	host = req.URL.Hostname()
	port = req.URL.Port()
	if host == "" {
		host = req.Host
		if strings.Contains(host, ":") {
			h, p, e := net.SplitHostPort(host)
			if e == nil {
				host = h
				port = p
			}
		}
	}
	if host == "" {
		return "", "", "", errors.New("missing host")
	}
	if port == "" {
		port = "80"
	}
	if req.URL.Path == "" {
		req.URL.Path = "/"
	}
	return scheme, host, port, nil
}

func httpAuthorized(req *http.Request, username, password string) bool {
	if username == "" {
		return true
	}
	v := req.Header.Get("Proxy-Authorization")
	if v == "" {
		return false
	}
	parts := strings.SplitN(v, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Basic") {
		return false
	}
	dec, err := base64.StdEncoding.DecodeString(strings.TrimSpace(parts[1]))
	if err != nil {
		return false
	}
	return string(dec) == username+":"+password
}

func (s *ProxyServer) httpAuthorized(req *http.Request) bool {
	return httpAuthorized(req, s.Username, s.Password)
}

func writeHTTP407(w io.Writer) error {
	_, err := io.WriteString(w, "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"proxy_pool\"\r\nConnection: close\r\n\r\n")
	return err
}

func writeHTTP502(w io.Writer, cause error) error {
	msg := "Bad Gateway"
	if cause != nil {
		msg = msg + ": " + cause.Error()
	}
	body := msg + "\n"
	_, err := fmt.Fprintf(w, "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(body), body)
	return err
}

func stripHopByHop(h http.Header) {
	for _, k := range []string{
		"Connection",
		"Proxy-Connection",
		"Keep-Alive",
		"Proxy-Authenticate",
		"Proxy-Authorization",
		"Te",
		"Trailer",
		"Transfer-Encoding",
		"Upgrade",
	} {
		h.Del(k)
	}
}

func splitHostPortDefault(hostport string, defaultPort string) (host, port string) {
	hostport = strings.TrimSpace(hostport)
	if hostport == "" {
		return "", defaultPort
	}
	if strings.Contains(hostport, ":") {
		h, p, err := net.SplitHostPort(hostport)
		if err == nil && h != "" && p != "" {
			return h, p
		}
		// Sometimes CONNECT host:443 doesn't have brackets for IPv6; ignore.
		if idx := strings.LastIndex(hostport, ":"); idx > 0 {
			return hostport[:idx], hostport[idx+1:]
		}
	}
	return hostport, defaultPort
}
