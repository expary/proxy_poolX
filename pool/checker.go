package pool

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"proxy_pool/db"
)

type Checker struct {
	Store       *db.Store
	Manager     *Manager
	CheckURL    string
	CheckMode   string
	Timeout     time.Duration
	Concurrency int
	InsecureTLS bool
}

type CheckerStats struct {
	Targets               int64
	Checked               int64
	Success               int64
	Failure               int64
	Deleted               int64
	DeletedByLat          int64
	DeletedByFailCount    int64
	DeletedByScore        int64
	DeletedByUnknown      int64
	PromotedToAlive       int64
	PromotedToStable      int64
	DemotedToNew          int64
	DemotedToAlive        int64
	SuccessLatencyTotalNS int64
	SuccessLatencyMaxNS   int64
	FailureLatencyTotalNS int64
	FailureLatencyMaxNS   int64
	UpdateErrors          int64
}

func (c *Checker) RunOnce(ctx context.Context) error {
	_, err := c.RunOnceWithStats(ctx)
	return err
}

func (c *Checker) RunOnceWithStats(ctx context.Context) (CheckerStats, error) {
	var stats CheckerStats
	if c == nil || c.Store == nil || c.Manager == nil {
		return stats, errors.New("checker not initialized")
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 100
	}

	var proxies []db.Proxy
	for _, st := range []string{StatusNew, StatusAlive, StatusStable} {
		ps, err := c.Store.ListProxies(ctx, db.ListFilter{Status: st, Limit: 5000})
		if err != nil {
			return stats, err
		}
		proxies = append(proxies, ps...)
	}
	if len(proxies) == 0 {
		return stats, nil
	}
	stats.Targets = int64(len(proxies))

	sem := make(chan struct{}, c.Concurrency)
	var wg sync.WaitGroup
	for _, p := range proxies {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()

			atomic.AddInt64(&stats.Checked, 1)
			alive, latency, err := c.checkOne(ctx, p)
			now := time.Now()
			if err != nil || !alive {
				atomic.AddInt64(&stats.Failure, 1)
				atomic.AddInt64(&stats.FailureLatencyTotalNS, latency.Nanoseconds())
				atomicMaxInt64(&stats.FailureLatencyMaxNS, latency.Nanoseconds())

				res, upErr := c.Manager.OnFailureEx(context.Background(), p.ID, latency, now)
				if upErr != nil {
					atomic.AddInt64(&stats.UpdateErrors, 1)
				}
				if res.Deleted {
					atomic.AddInt64(&stats.Deleted, 1)
					switch res.DeleteReason {
					case DeleteReasonLatency:
						atomic.AddInt64(&stats.DeletedByLat, 1)
					case DeleteReasonFailCount:
						atomic.AddInt64(&stats.DeletedByFailCount, 1)
					case DeleteReasonScore:
						atomic.AddInt64(&stats.DeletedByScore, 1)
					default:
						atomic.AddInt64(&stats.DeletedByUnknown, 1)
					}
				} else {
					applyTransitionStats(&stats, res.FromStatus, res.ToStatus)
				}
				return
			}
			atomic.AddInt64(&stats.Success, 1)
			atomic.AddInt64(&stats.SuccessLatencyTotalNS, latency.Nanoseconds())
			atomicMaxInt64(&stats.SuccessLatencyMaxNS, latency.Nanoseconds())

			res, upErr := c.Manager.OnSuccessEx(context.Background(), p.ID, latency, now)
			if upErr != nil {
				atomic.AddInt64(&stats.UpdateErrors, 1)
			}
			if res.Deleted {
				atomic.AddInt64(&stats.Deleted, 1)
				switch res.DeleteReason {
				case DeleteReasonLatency:
					atomic.AddInt64(&stats.DeletedByLat, 1)
				case DeleteReasonFailCount:
					atomic.AddInt64(&stats.DeletedByFailCount, 1)
				case DeleteReasonScore:
					atomic.AddInt64(&stats.DeletedByScore, 1)
				default:
					atomic.AddInt64(&stats.DeletedByUnknown, 1)
				}
			} else {
				applyTransitionStats(&stats, res.FromStatus, res.ToStatus)
			}
		}()
	}
	wg.Wait()
	return stats, nil
}

func atomicMaxInt64(addr *int64, v int64) {
	for {
		cur := atomic.LoadInt64(addr)
		if v <= cur {
			return
		}
		if atomic.CompareAndSwapInt64(addr, cur, v) {
			return
		}
	}
}

func applyTransitionStats(stats *CheckerStats, fromStatus, toStatus string) {
	if stats == nil {
		return
	}
	if fromStatus == "" || toStatus == "" || fromStatus == toStatus {
		return
	}
	switch {
	case fromStatus == StatusNew && toStatus == StatusAlive:
		atomic.AddInt64(&stats.PromotedToAlive, 1)
	case fromStatus == StatusAlive && toStatus == StatusStable:
		atomic.AddInt64(&stats.PromotedToStable, 1)
	case fromStatus == StatusStable && toStatus == StatusAlive:
		atomic.AddInt64(&stats.DemotedToAlive, 1)
	case (fromStatus == StatusAlive || fromStatus == StatusStable) && toStatus == StatusNew:
		atomic.AddInt64(&stats.DemotedToNew, 1)
	}
}

func (c *Checker) checkOne(parent context.Context, p db.Proxy) (bool, time.Duration, error) {
	start := time.Now()
	if c.CheckURL == "" {
		return false, time.Since(start), errors.New("check url is empty")
	}
	u, err := url.Parse(c.CheckURL)
	if err != nil {
		return false, time.Since(start), err
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		if strings.EqualFold(u.Scheme, "https") {
			port = "443"
		} else {
			port = "80"
		}
	}
	path := u.RequestURI()
	if path == "" {
		path = "/"
	}

	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	checkMode := strings.ToLower(strings.TrimSpace(c.CheckMode))
	if checkMode == "" {
		checkMode = "http"
	}

	switch p.Type {
	case "http":
		if checkMode == "tcp" {
			err = checkTCPViaHTTPProxy(ctx, net.JoinHostPort(p.IP, strconv.Itoa(p.Port)), host, port)
		} else {
			err = checkViaHTTPProxy(ctx, net.JoinHostPort(p.IP, strconv.Itoa(p.Port)), host, port, u.Scheme, path, c.InsecureTLS)
		}
	case "socks5":
		if checkMode == "tcp" {
			err = checkTCPViaSOCKS5(ctx, net.JoinHostPort(p.IP, strconv.Itoa(p.Port)), host, port)
		} else {
			err = checkViaSOCKS5(ctx, net.JoinHostPort(p.IP, strconv.Itoa(p.Port)), host, port, u.Scheme, path, c.InsecureTLS)
		}
	default:
		return false, time.Since(start), fmt.Errorf("unsupported proxy type: %q", p.Type)
	}
	if err != nil {
		return false, time.Since(start), err
	}
	return true, time.Since(start), nil
}

func checkTCPViaHTTPProxy(ctx context.Context, proxyAddr, host, port string) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	setConnDeadline(conn, ctx)

	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	return httpConnectTunnel(br, bw, host, port)
}

func checkTCPViaSOCKS5(ctx context.Context, proxyAddr, host, port string) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	setConnDeadline(conn, ctx)

	if err := socks5NoAuth(conn); err != nil {
		return err
	}
	return socks5Connect(conn, host, port)
}

func checkViaHTTPProxy(ctx context.Context, proxyAddr, host, port, scheme, path string, insecureTLS bool) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	setConnDeadline(conn, ctx)

	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)

	if strings.EqualFold(scheme, "https") {
		if err := httpConnectTunnel(br, bw, host, port); err != nil {
			return err
		}
		bc := &bufferedConn{Conn: conn, r: br}
		tlsConn := tls.Client(bc, &tls.Config{ServerName: host, InsecureSkipVerify: insecureTLS})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return err
		}
		return httpGetStatus(ctx, tlsConn, host, path)
	}

	fullURL := "http://" + net.JoinHostPort(host, port) + path
	if _, err := fmt.Fprintf(bw, "GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", fullURL, host); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	_, err = readHTTPStatusLine(br)
	return err
}

func checkViaSOCKS5(ctx context.Context, proxyAddr, host, port, scheme, path string, insecureTLS bool) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	setConnDeadline(conn, ctx)

	if err := socks5NoAuth(conn); err != nil {
		return err
	}
	if err := socks5Connect(conn, host, port); err != nil {
		return err
	}

	if strings.EqualFold(scheme, "https") {
		tlsConn := tls.Client(conn, &tls.Config{ServerName: host, InsecureSkipVerify: insecureTLS})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return err
		}
		return httpGetStatus(ctx, tlsConn, host, path)
	}

	return httpGetStatus(ctx, conn, host, path)
}

func httpConnectTunnel(br *bufio.Reader, bw *bufio.Writer, host, port string) error {
	if _, err := fmt.Fprintf(bw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Connection: keep-alive\r\n\r\n", net.JoinHostPort(host, port), host); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	code, err := readHTTPStatusLine(br)
	if err != nil {
		return err
	}
	if code/100 != 2 {
		return fmt.Errorf("http proxy connect failed: status=%d", code)
	}
	if err := drainHTTPHeaders(br); err != nil {
		return err
	}
	return nil
}

func httpGetStatus(ctx context.Context, conn net.Conn, host, path string) error {
	setConnDeadline(conn, ctx)
	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)
	if _, err := fmt.Fprintf(bw, "GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", path, host); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	code, err := readHTTPStatusLine(br)
	if err != nil {
		return err
	}
	if code/100 != 2 && code/100 != 3 {
		return fmt.Errorf("unexpected status=%d", code)
	}
	return nil
}

func readHTTPStatusLine(br *bufio.Reader) (int, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return 0, err
	}
	parts := strings.SplitN(strings.TrimSpace(line), " ", 3)
	if len(parts) < 2 {
		return 0, fmt.Errorf("bad http status line: %q", strings.TrimSpace(line))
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
		return fmt.Errorf("socks5 auth negotiation failed: %x %x", resp[0], resp[1])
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

	// Reply: VER REP RSV ATYP BND.ADDR BND.PORT
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return err
	}
	if hdr[0] != 0x05 || hdr[1] != 0x00 {
		return fmt.Errorf("socks5 connect failed: rep=%x", hdr[1])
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
		return fmt.Errorf("socks5 unknown atyp=%x", hdr[3])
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

func setConnDeadline(conn net.Conn, ctx context.Context) {
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}
