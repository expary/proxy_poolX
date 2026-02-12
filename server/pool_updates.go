package server

import (
	"context"
	"sync/atomic"
	"time"
)

const poolUpdateTimeout = 2 * time.Second

const (
	poolUpdateOpMarkUsed  = "mark_used"
	poolUpdateOpOnFailure = "on_failure"
	poolUpdateOpOnSuccess = "on_success"
)

type poolUpdateMetrics struct {
	markUsedOK  atomic.Int64
	markUsedErr atomic.Int64

	onFailureOK  atomic.Int64
	onFailureErr atomic.Int64

	onSuccessOK  atomic.Int64
	onSuccessErr atomic.Int64
}

type PoolUpdateMetricsSnapshot struct {
	MarkUsedOK  int64
	MarkUsedErr int64

	OnFailureOK  int64
	OnFailureErr int64

	OnSuccessOK  int64
	OnSuccessErr int64
}

func (m *poolUpdateMetrics) record(operation string, success bool) {
	if m == nil {
		return
	}
	var okCounter, errCounter *atomic.Int64
	switch operation {
	case poolUpdateOpMarkUsed:
		okCounter, errCounter = &m.markUsedOK, &m.markUsedErr
	case poolUpdateOpOnFailure:
		okCounter, errCounter = &m.onFailureOK, &m.onFailureErr
	case poolUpdateOpOnSuccess:
		okCounter, errCounter = &m.onSuccessOK, &m.onSuccessErr
	default:
		return
	}
	if success {
		okCounter.Add(1)
		return
	}
	errCounter.Add(1)
}

func (m *poolUpdateMetrics) snapshot() PoolUpdateMetricsSnapshot {
	if m == nil {
		return PoolUpdateMetricsSnapshot{}
	}
	return PoolUpdateMetricsSnapshot{
		MarkUsedOK:   m.markUsedOK.Load(),
		MarkUsedErr:  m.markUsedErr.Load(),
		OnFailureOK:  m.onFailureOK.Load(),
		OnFailureErr: m.onFailureErr.Load(),
		OnSuccessOK:  m.onSuccessOK.Load(),
		OnSuccessErr: m.onSuccessErr.Load(),
	}
}

func (s *ProxyServer) PoolUpdateMetricsSnapshot() PoolUpdateMetricsSnapshot {
	if s == nil {
		return PoolUpdateMetricsSnapshot{}
	}
	return s.poolUpdateMetrics.snapshot()
}

func (s *ProxyServer) recordPoolUpdate(operation string, success bool) {
	if s == nil {
		return
	}
	s.poolUpdateMetrics.record(operation, success)
}

func (s *ProxyServer) markProxyUsed(ctx context.Context, proxyID int64) error {
	if s == nil || s.Pool == nil {
		return nil
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	err := s.Pool.MarkUsed(ctx2, proxyID, time.Now())
	s.recordPoolUpdate(poolUpdateOpMarkUsed, err == nil)
	return err
}

func (s *ProxyServer) recordProxyFailure(ctx context.Context, proxyID int64, latency time.Duration, now time.Time) error {
	if s == nil || s.Pool == nil {
		return nil
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	err := s.Pool.OnFailure(ctx2, proxyID, latency, now)
	s.recordPoolUpdate(poolUpdateOpOnFailure, err == nil)
	return err
}

func (s *ProxyServer) recordProxySuccess(ctx context.Context, proxyID int64, latency time.Duration, now time.Time) error {
	if s == nil || s.Pool == nil {
		return nil
	}
	ctx2, cancel := context.WithTimeout(ctx, poolUpdateTimeout)
	defer cancel()
	err := s.Pool.OnSuccess(ctx2, proxyID, latency, now)
	s.recordPoolUpdate(poolUpdateOpOnSuccess, err == nil)
	return err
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
