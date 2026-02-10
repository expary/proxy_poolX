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
	store  *db.Store
	scorer Scorer
	rnd    *rand.Rand
	rndMu  sync.Mutex
}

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
	if m == nil || m.store == nil {
		return db.Proxy{}, errors.New("pool manager not initialized")
	}
	f := db.ListFilter{
		MinScore:  60,
		ProxyType: opt.ProxyType,
		Limit:     800,
	}

	// We treat both alive and stable as eligible.
	alive, err := m.store.ListProxies(ctx, fWithStatus(f, StatusAlive))
	if err != nil {
		return db.Proxy{}, err
	}
	stable, err := m.store.ListProxies(ctx, fWithStatus(f, StatusStable))
	if err != nil {
		return db.Proxy{}, err
	}
	if len(exclude) > 0 {
		alive = filterExcluded(alive, exclude)
		stable = filterExcluded(stable, exclude)
	}

	switch opt.Strategy {
	case StrategyLowLatency:
		candidates := append(alive, stable...)
		candidates = filterLowLatency(candidates)
		if len(candidates) == 0 {
			return db.Proxy{}, errors.New("no low-latency proxies")
		}
		return m.weightedRandom(candidates), nil
	case StrategyStableFirst:
		if len(stable) > 0 {
			return m.weightedRandom(stable), nil
		}
		if len(alive) == 0 {
			return db.Proxy{}, errors.New("no available proxies")
		}
		return m.weightedRandom(alive), nil
	case StrategyWeighted, "":
		candidates := append(alive, stable...)
		if len(candidates) == 0 {
			return db.Proxy{}, errors.New("no available proxies")
		}
		return m.weightedRandom(candidates), nil
	default:
		candidates := append(alive, stable...)
		if len(candidates) == 0 {
			return db.Proxy{}, errors.New("no available proxies")
		}
		return m.weightedRandom(candidates), nil
	}
}

func (m *Manager) MarkUsed(ctx context.Context, id int64, now time.Time) error {
	return m.store.TouchLastUsed(ctx, id, now)
}

func (m *Manager) OnSuccess(ctx context.Context, id int64, latency time.Duration, now time.Time) error {
	p, err := m.store.GetProxyByID(ctx, id)
	if err != nil {
		return err
	}
	updated, del := m.scorer.OnSuccess(p, latency, now)
	if del {
		return m.store.DeleteProxy(ctx, id)
	}
	return m.store.UpdateProxyStats(ctx, updated)
}

func (m *Manager) OnFailure(ctx context.Context, id int64, latency time.Duration, now time.Time) error {
	p, err := m.store.GetProxyByID(ctx, id)
	if err != nil {
		return err
	}
	updated, del := m.scorer.OnFailure(p, latency, now)
	if del {
		return m.store.DeleteProxy(ctx, id)
	}
	return m.store.UpdateProxyStats(ctx, updated)
}

func (m *Manager) CleanupNoSuccess(ctx context.Context, maxAge time.Duration, now time.Time) (int64, error) {
	cutoff := now.Add(-maxAge)
	return m.store.DeleteNoSuccessSince(ctx, cutoff)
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
