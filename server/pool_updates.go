package server

import (
	"context"
	"time"
)

const poolUpdateTimeout = 2 * time.Second

func (s *ProxyServer) markProxyUsed(ctx context.Context, proxyID int64) {
	if s == nil || s.Pool == nil {
		return
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	_ = s.Pool.MarkUsed(ctx2, proxyID, time.Now())
}

func (s *ProxyServer) recordProxyFailure(ctx context.Context, proxyID int64, latency time.Duration, now time.Time) {
	if s == nil || s.Pool == nil {
		return
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	_ = s.Pool.OnFailure(ctx2, proxyID, latency, now)
}

func (s *ProxyServer) recordProxySuccess(ctx context.Context, proxyID int64, latency time.Duration, now time.Time) {
	if s == nil || s.Pool == nil {
		return
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	_ = s.Pool.OnSuccess(ctx2, proxyID, latency, now)
}
