package pool

import (
	"database/sql"
	"time"

	"proxy_pool/db"
)

const (
	StatusNew    = "new"
	StatusAlive  = "alive"
	StatusStable = "stable"
)

// MaxAllowedLatency controls how slow a proxy is allowed to be before being
// considered unusable and deleted. Set to 0 to disable latency-based deletion.
var MaxAllowedLatency = 6 * time.Second

type Scorer struct{}

func (Scorer) OnSuccess(p db.Proxy, latency time.Duration, now time.Time) (db.Proxy, bool) {
	p.Score += 5
	p.SuccessCount++
	p.FailCount = 0
	p.SuccessStreak++

	latMS := float64(latency.Milliseconds())
	p.LatencyMS = sql.NullFloat64{Valid: true, Float64: latMS}
	p.LastCheck = sql.NullTime{Valid: true, Time: now}
	p.LastSuccess = sql.NullTime{Valid: true, Time: now}

	if MaxAllowedLatency > 0 && latency > MaxAllowedLatency {
		return p, true
	}

	if latency > 5*time.Second {
		p.Score -= 30
	} else if latency > 2*time.Second {
		p.Score -= 10
	}

	if p.Score <= 0 {
		return p, true
	}

	if p.Score >= 60 {
		if p.SuccessStreak >= 5 {
			p.Status = StatusStable
		} else {
			p.Status = StatusAlive
		}
	} else {
		p.Status = StatusNew
	}
	return p, false
}

func (Scorer) OnFailure(p db.Proxy, latency time.Duration, now time.Time) (db.Proxy, bool) {
	p.Score -= 15
	p.FailCount++
	p.SuccessStreak = 0
	p.LastCheck = sql.NullTime{Valid: true, Time: now}

	if MaxAllowedLatency > 0 && latency > MaxAllowedLatency {
		return p, true
	}
	if p.FailCount >= 3 || p.Score <= 0 {
		return p, true
	}
	if p.Score >= 60 {
		p.Status = StatusAlive
	} else {
		p.Status = StatusNew
	}
	return p, false
}
