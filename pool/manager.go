package pool

import (
	"context"
	"errors"
	"math/rand"
	"sort"
	"sync"
	"time"

	"proxy_pool/db"
)

type Manager struct {
	store            *db.Store
	scorer           Scorer
	rnd              *rand.Rand
	rndMu            sync.Mutex
	MinReuseInterval time.Duration
}

var (
	ErrNoAvailableProxies  = errors.New("no available proxies")
	ErrNoLowLatencyProxies = errors.New("no low-latency proxies")
)

type UpdateResult struct {
	Deleted      bool
	DeleteReason string
	FromStatus   string
	ToStatus     string
}

const (
	DeleteReasonLatency   = "latency"
	DeleteReasonFailCount = "fail_count"
	DeleteReasonScore     = "score"
	DeleteReasonUnknown   = "unknown"
)

type SelectStrategy string

const (
	StrategyWeighted    SelectStrategy = "weighted"
	StrategyLowLatency  SelectStrategy = "low_latency"
	StrategyStableFirst SelectStrategy = "stable_first"
)

type SelectOptions struct {
	ProxyType string
	Strategy  SelectStrategy
}

func NewManager(store *db.Store) *Manager {
	return &Manager{
		store:  store,
		scorer: Scorer{},
		rnd:    rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (m *Manager) Select(ctx context.Context, opt SelectOptions) (db.Proxy, error) {
	return m.SelectExcluding(ctx, opt, nil)
}

func (m *Manager) SelectExcluding(ctx context.Context, opt SelectOptions, exclude map[int64]struct{}) (db.Proxy, error) {
	p, _, err := m.SelectExcludingEx(ctx, opt, exclude)
	return p, err
}

func (m *Manager) SelectExcludingEx(ctx context.Context, opt SelectOptions, exclude map[int64]struct{}) (db.Proxy, int, error) {
	if m == nil || m.store == nil {
		return db.Proxy{}, 0, errors.New("pool manager not initialized")
	}
	now := time.Now()

	f := db.ListFilter{
		MinScore:  60,
		ProxyType: opt.ProxyType,
		Limit:     800,
	}

	// We treat both alive and stable as eligible.
	alive, err := m.store.ListProxies(ctx, fWithStatus(f, StatusAlive))
	if err != nil {
		return db.Proxy{}, 0, err
	}
	stable, err := m.store.ListProxies(ctx, fWithStatus(f, StatusStable))
	if err != nil {
		return db.Proxy{}, 0, err
	}
	if len(exclude) > 0 {
		alive = filterExcluded(alive, exclude)
		stable = filterExcluded(stable, exclude)
	}

	remainingEligible := 0
	switch opt.Strategy {
	case StrategyLowLatency:
		for _, p := range alive {
			if p.LatencyMS.Valid {
				remainingEligible++
			}
		}
		for _, p := range stable {
			if p.LatencyMS.Valid {
				remainingEligible++
			}
		}
	default:
		remainingEligible = len(alive) + len(stable)
	}

	aliveFresh := alive
	stableFresh := stable
	if m.MinReuseInterval > 0 {
		cutoff := now.Add(-m.MinReuseInterval)
		aliveFresh = filterNotUsedSince(alive, cutoff)
		stableFresh = filterNotUsedSince(stable, cutoff)
	}

	switch opt.Strategy {
	case StrategyLowLatency:
		candidates := append(aliveFresh, stableFresh...)
		candidates = filterLowLatency(candidates)
		if len(candidates) == 0 {
			candidates = append(alive, stable...)
		}
		candidates = filterLowLatency(candidates)
		if len(candidates) == 0 {
			return db.Proxy{}, remainingEligible, ErrNoLowLatencyProxies
		}
		return m.weightedRandom(candidates), remainingEligible, nil
	case StrategyStableFirst:
		if len(stableFresh) > 0 {
			return m.weightedRandom(stableFresh), remainingEligible, nil
		}
		if len(stable) > 0 && len(aliveFresh) > 0 {
			return m.weightedRandom(aliveFresh), remainingEligible, nil
		}
		if len(stable) > 0 {
			return m.weightedRandom(stable), remainingEligible, nil
		}
		if len(aliveFresh) > 0 {
			return m.weightedRandom(aliveFresh), remainingEligible, nil
		}
		if len(alive) == 0 {
			return db.Proxy{}, remainingEligible, ErrNoAvailableProxies
		}
		return m.weightedRandom(alive), remainingEligible, nil
	case StrategyWeighted, "":
		candidates := append(aliveFresh, stableFresh...)
		if len(candidates) == 0 {
			candidates = append(alive, stable...)
		}
		if len(candidates) == 0 {
			return db.Proxy{}, remainingEligible, ErrNoAvailableProxies
		}
		return m.weightedRandom(candidates), remainingEligible, nil
	default:
		candidates := append(aliveFresh, stableFresh...)
		if len(candidates) == 0 {
			candidates = append(alive, stable...)
		}
		if len(candidates) == 0 {
			return db.Proxy{}, remainingEligible, ErrNoAvailableProxies
		}
		return m.weightedRandom(candidates), remainingEligible, nil
	}
}

func (m *Manager) MarkUsed(ctx context.Context, id int64, now time.Time) error {
	if m == nil || m.store == nil {
		return errors.New("pool manager not initialized")
	}
	return m.store.TouchLastUsed(ctx, id, now)
}

func (m *Manager) OnSuccess(ctx context.Context, id int64, latency time.Duration, now time.Time) error {
	_, err := m.OnSuccessEx(ctx, id, latency, now)
	return err
}

func (m *Manager) OnSuccessEx(ctx context.Context, id int64, latency time.Duration, now time.Time) (UpdateResult, error) {
	var res UpdateResult
	if m == nil || m.store == nil {
		return res, errors.New("pool manager not initialized")
	}
	p, err := m.store.GetProxyByID(ctx, id)
	if err != nil {
		return res, err
	}
	res.FromStatus = p.Status

	updated, del := m.scorer.OnSuccess(p, latency, now)
	if del {
		if err := m.store.DeleteProxy(ctx, id); err != nil {
			return res, err
		}
		res.Deleted = true
		res.DeleteReason = deleteReasonOnSuccess(updated, latency)
		return res, nil
	}
	res.ToStatus = updated.Status
	return res, m.store.UpdateProxyStats(ctx, updated)
}

func (m *Manager) OnFailure(ctx context.Context, id int64, latency time.Duration, now time.Time) error {
	_, err := m.OnFailureEx(ctx, id, latency, now)
	return err
}

func (m *Manager) OnFailureEx(ctx context.Context, id int64, latency time.Duration, now time.Time) (UpdateResult, error) {
	var res UpdateResult
	if m == nil || m.store == nil {
		return res, errors.New("pool manager not initialized")
	}
	p, err := m.store.GetProxyByID(ctx, id)
	if err != nil {
		return res, err
	}
	res.FromStatus = p.Status

	updated, del := m.scorer.OnFailure(p, latency, now)
	if del {
		if err := m.store.DeleteProxy(ctx, id); err != nil {
			return res, err
		}
		res.Deleted = true
		res.DeleteReason = deleteReasonOnFailure(updated, latency)
		return res, nil
	}
	res.ToStatus = updated.Status
	return res, m.store.UpdateProxyStats(ctx, updated)
}

func (m *Manager) CleanupNoSuccess(ctx context.Context, maxAge time.Duration, now time.Time) (int64, error) {
	if m == nil || m.store == nil {
		return 0, errors.New("pool manager not initialized")
	}
	cutoff := now.Add(-maxAge)
	return m.store.DeleteNoSuccessSince(ctx, cutoff)
}

func deleteReasonOnSuccess(updated db.Proxy, latency time.Duration) string {
	if MaxAllowedLatency > 0 && latency > MaxAllowedLatency {
		return DeleteReasonLatency
	}
	if updated.Score <= 0 {
		return DeleteReasonScore
	}
	return DeleteReasonUnknown
}

func deleteReasonOnFailure(updated db.Proxy, latency time.Duration) string {
	if MaxAllowedLatency > 0 && latency > MaxAllowedLatency {
		return DeleteReasonLatency
	}
	if updated.FailCount >= 3 {
		return DeleteReasonFailCount
	}
	if updated.Score <= 0 {
		return DeleteReasonScore
	}
	return DeleteReasonUnknown
}

func fWithStatus(f db.ListFilter, status string) db.ListFilter {
	f.Status = status
	return f
}

func filterLowLatency(in []db.Proxy) []db.Proxy {
	out := make([]db.Proxy, 0, len(in))
	for _, p := range in {
		if !p.LatencyMS.Valid {
			continue
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].LatencyMS.Float64 < out[j].LatencyMS.Float64
	})
	if len(out) > 50 {
		out = out[:50]
	}
	return out
}

func filterExcluded(in []db.Proxy, exclude map[int64]struct{}) []db.Proxy {
	if len(exclude) == 0 {
		return in
	}
	out := in[:0]
	for _, p := range in {
		if _, found := exclude[p.ID]; found {
			continue
		}
		out = append(out, p)
	}
	return out
}

func filterNotUsedSince(in []db.Proxy, cutoff time.Time) []db.Proxy {
	if len(in) == 0 {
		return nil
	}
	out := make([]db.Proxy, 0, len(in))
	for _, p := range in {
		if p.LastUsed.Valid && p.LastUsed.Time.After(cutoff) {
			continue
		}
		out = append(out, p)
	}
	return out
}

func (m *Manager) weightedRandom(in []db.Proxy) db.Proxy {
	total := 0
	for _, p := range in {
		if p.Score > 0 {
			total += p.Score
		}
	}
	if total <= 0 {
		m.rndMu.Lock()
		idx := m.rnd.Intn(len(in))
		m.rndMu.Unlock()
		return in[idx]
	}
	m.rndMu.Lock()
	n := m.rnd.Intn(total)
	m.rndMu.Unlock()
	acc := 0
	for _, p := range in {
		w := p.Score
		if w < 0 {
			w = 0
		}
		acc += w
		if n < acc {
			return p
		}
	}
	return in[len(in)-1]
}
