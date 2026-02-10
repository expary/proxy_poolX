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
)

func (s *ProxyServer) handleSOCKS5(ctx context.Context, clientConn net.Conn, br *bufio.Reader) {
	if err := s.socks5Handshake(clientConn, br); err != nil {
		return
	}
	host, port, err := socks5ReadConnectRequest(br)
	if err != nil {
		_ = socks5Reply(clientConn, 0x01)
		return
	}

	decision, err := s.decide(host)
	if err != nil {
		_ = socks5Reply(clientConn, 0x01)
		return
	}

	upConn, _, err := s.dialTunnel(ctx, host, port, decision)
	if err != nil {
		_ = socks5Reply(clientConn, 0x01)
		return
	}
	defer func() { _ = upConn.Close() }()

	if err := socks5Reply(clientConn, 0x00); err != nil {
		return
	}

	if s.MaxTunnelDuration > 0 {
		dl := time.Now().Add(s.MaxTunnelDuration)
		_ = clientConn.SetDeadline(dl)
		_ = upConn.SetDeadline(dl)
	}

	cbc := &bufferedConn{Conn: clientConn, r: br}
	bidirectionalCopy(cbc, upConn)
}

func (s *ProxyServer) socks5Handshake(conn net.Conn, br *bufio.Reader) error {
	ver, err := br.ReadByte()
	if err != nil {
		return err
	}
	if ver != 0x05 {
		return errors.New("not socks5")
	}
	nm, err := br.ReadByte()
	if err != nil {
		return err
	}
	methods := make([]byte, int(nm))
	if _, err := io.ReadFull(br, methods); err != nil {
		return err
	}

	needAuth := s.Username != ""
	if needAuth {
		if !containsByte(methods, 0x02) {
			_, _ = conn.Write([]byte{0x05, 0xff})
			return errors.New("socks5: client does not support user/pass auth")
		}
		if _, err := conn.Write([]byte{0x05, 0x02}); err != nil {
			return err
		}
		if err := socks5UserPassAuth(br, conn, s.Username, s.Password); err != nil {
			return err
		}
		return nil
	}

	if !containsByte(methods, 0x00) {
		_, _ = conn.Write([]byte{0x05, 0xff})
		return errors.New("socks5: client does not support no-auth")
	}
	_, err = conn.Write([]byte{0x05, 0x00})
	return err
}

func socks5UserPassAuth(br *bufio.Reader, conn net.Conn, username, password string) error {
	ver, err := br.ReadByte()
	if err != nil {
		return err
	}
	if ver != 0x01 {
		_, _ = conn.Write([]byte{0x01, 0x01})
		return errors.New("socks5: bad auth version")
	}
	ulen, err := br.ReadByte()
	if err != nil {
		return err
	}
	ub := make([]byte, int(ulen))
	if _, err := io.ReadFull(br, ub); err != nil {
		return err
	}
	plen, err := br.ReadByte()
	if err != nil {
		return err
	}
	pb := make([]byte, int(plen))
	if _, err := io.ReadFull(br, pb); err != nil {
		return err
	}

	ok := string(ub) == username && string(pb) == password
	if ok {
		_, err = conn.Write([]byte{0x01, 0x00})
		return err
	}
	_, _ = conn.Write([]byte{0x01, 0x01})
	return errors.New("socks5: bad credentials")
}

func socks5ReadConnectRequest(br *bufio.Reader) (host string, port string, err error) {
	var hdr [4]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return "", "", err
	}
	if hdr[0] != 0x05 {
		return "", "", errors.New("socks5: bad version")
	}
	if hdr[1] != 0x01 {
		return "", "", errors.New("socks5: only CONNECT supported")
	}
	atyp := hdr[3]

	switch atyp {
	case 0x01: // IPv4
		var ip [4]byte
		if _, err := io.ReadFull(br, ip[:]); err != nil {
			return "", "", err
		}
		host = net.IP(ip[:]).String()
	case 0x03: // DOMAIN
		l, err := br.ReadByte()
		if err != nil {
			return "", "", err
		}
		b := make([]byte, int(l))
		if _, err := io.ReadFull(br, b); err != nil {
			return "", "", err
		}
		host = string(b)
	case 0x04: // IPv6
		var ip [16]byte
		if _, err := io.ReadFull(br, ip[:]); err != nil {
			return "", "", err
		}
		host = net.IP(ip[:]).String()
	default:
		return "", "", fmt.Errorf("socks5: unsupported atyp=%x", atyp)
	}

	var pb [2]byte
	if _, err := io.ReadFull(br, pb[:]); err != nil {
		return "", "", err
	}
	pn := int(pb[0])<<8 | int(pb[1])
	if pn <= 0 || pn > 65535 {
		return "", "", errors.New("socks5: invalid port")
	}
	return strings.TrimSpace(host), strconv.Itoa(pn), nil
}

func socks5Reply(w io.Writer, rep byte) error {
	// VER REP RSV ATYP BND.ADDR BND.PORT
	_, err := w.Write([]byte{0x05, rep, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	return err
}

func containsByte(b []byte, v byte) bool {
	for _, x := range b {
		if x == v {
			return true
		}
	}
	return false
}
