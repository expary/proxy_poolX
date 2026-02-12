package server

import (
	"context"
	"time"
)

const poolUpdateTimeout = 2 * time.Second

func (s *ProxyServer) markProxyUsed(ctx context.Context, proxyID int64) error {
	if s == nil || s.Pool == nil {
		return nil
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	return s.Pool.MarkUsed(ctx2, proxyID, time.Now())
}

func (s *ProxyServer) recordProxyFailure(ctx context.Context, proxyID int64, latency time.Duration, now time.Time) error {
	if s == nil || s.Pool == nil {
		return nil
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	return s.Pool.OnFailure(ctx2, proxyID, latency, now)
}

func (s *ProxyServer) recordProxySuccess(ctx context.Context, proxyID int64, latency time.Duration, now time.Time) error {
	if s == nil || s.Pool == nil {
		return nil
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	return s.Pool.OnSuccess(ctx2, proxyID, latency, now)
}

func (s *ProxyServer) logPoolUpdateErr(msg string, err error) {
	if err == nil {
		return
	}
	if s == nil || s.Logger == nil {
		return
	}
	s.Logger.Printf("%s: %v", msg, err)
}
