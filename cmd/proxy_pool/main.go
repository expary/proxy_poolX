package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"proxy_pool/config"
	"proxy_pool/db"
	"proxy_pool/fetcher"
	"proxy_pool/pool"
	"proxy_pool/server"
)

func main() {
	var configPath string
	var mode string
	const defaultConfigPath = "config/config.yaml"
	flag.StringVar(&configPath, "config", defaultConfigPath, "config file path")
	flag.StringVar(&mode, "mode", "serve", "run mode: serve|pool|oneshot")
	flag.Parse()

	configPath = resolveDefaultConfigPath(configPath, defaultConfigPath)
	if abs, err := filepath.Abs(configPath); err == nil {
		configPath = abs
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	repoRoot := findRepoRoot(filepath.Dir(configPath))
	cfg.Database.Path = resolvePath(repoRoot, cfg.Database.Path)
	cfg.Log.Path = resolvePath(repoRoot, cfg.Log.Path)
	cfg.Rules.Path = resolvePath(repoRoot, cfg.Rules.Path)
	sources := cfg.Fetcher.Sources()
	for i := range sources {
		sources[i] = resolveFetcherURL(repoRoot, sources[i])
	}
	cfg.Fetcher.URLs = sources
	cfg.Fetcher.URL = ""

	closeLog, err := setupLogging(cfg.Log.Path)
	if err != nil {
		log.Fatalf("setup logging: %v", err)
	}
	defer closeLog()

	if cfg.Health.MaxAllowedLatencySeconds != nil {
		secs := *cfg.Health.MaxAllowedLatencySeconds
		if secs <= 0 {
			pool.MaxAllowedLatency = 0
		} else {
			pool.MaxAllowedLatency = time.Duration(secs) * time.Second
		}
	}

	ctx, cancel := signalContext()
	defer cancel()

	store, err := db.Open(cfg.Database.Path)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer func() { _ = store.Close() }()
	if err := store.Init(ctx); err != nil {
		log.Fatalf("init db: %v", err)
	}

	mgr := pool.NewManager(store)
	if cfg.Proxy.MinReuseIntervalSeconds > 0 {
		mgr.MinReuseInterval = time.Duration(cfg.Proxy.MinReuseIntervalSeconds) * time.Second
	}

	router := server.Router{}
	if r, err := server.LoadRouter(cfg.Rules.Path); err == nil {
		router = r
	} else {
		log.Printf("load rules failed (%s): %v; using defaults", cfg.Rules.Path, err)
	}

	httpClient := &http.Client{Timeout: time.Duration(cfg.Fetcher.TimeoutSeconds) * time.Second}

	log.Printf(
		"db=%s listen=%s mode=%s fetch_urls=%s min_reuse=%s max_tunnel=%s",
		cfg.Database.Path,
		cfg.Proxy.Listen,
		mode,
		strings.Join(cfg.Fetcher.Sources(), ","),
		mgr.MinReuseInterval,
		(time.Duration(cfg.Proxy.MaxTunnelDurationSeconds) * time.Second),
	)

	if err := fetchOnce(ctx, store, httpClient, cfg); err != nil {
		log.Printf("fetch once: %v", err)
	}
	if _, err := logDBSummary(ctx, store); err != nil {
		log.Printf("db summary: %v", err)
	}

	switch mode {
	case "oneshot":
		if err := runHealthOnce(ctx, store, mgr, cfg); err != nil {
			log.Printf("health once: %v", err)
		}
		if _, err := logDBSummary(ctx, store); err != nil {
			log.Printf("db summary: %v", err)
		}
		return
	case "pool":
		go runFetcherLoop(ctx, store, httpClient, cfg)
		go runHealthLoop(ctx, store, mgr, cfg)
		<-ctx.Done()
		return
	case "serve", "":
	default:
		log.Fatalf("unknown mode: %s", mode)
	}

	go runFetcherLoop(ctx, store, httpClient, cfg)
	go runHealthLoop(ctx, store, mgr, cfg)

	srv := &server.ProxyServer{
		ListenAddr:        cfg.Proxy.Listen,
		Username:          cfg.Auth.Username,
		Password:          cfg.Auth.Password,
		Router:            router,
		Pool:              mgr,
		RetryOnFailure:    cfg.Proxy.RetryOnFailure,
		MaxAttempts:       cfg.Proxy.MaxAttempts,
		MaxTunnelDuration: time.Duration(cfg.Proxy.MaxTunnelDurationSeconds) * time.Second,
	}
	if err := srv.Serve(ctx); err != nil {
		log.Fatalf("proxy server: %v", err)
	}
}

func runFetcherLoop(ctx context.Context, store *db.Store, httpClient *http.Client, cfg config.Config) {
	interval := time.Duration(cfg.Fetcher.IntervalMinutes) * time.Minute
	if interval <= 0 {
		interval = 60 * time.Minute
	}
	if err := fetchOnce(ctx, store, httpClient, cfg); err != nil {
		log.Printf("fetch once: %v", err)
	}
	if _, err := logDBSummary(ctx, store); err != nil {
		log.Printf("db summary: %v", err)
	}

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := fetchOnce(ctx, store, httpClient, cfg); err != nil {
				log.Printf("fetch once: %v", err)
			}
			if _, err := logDBSummary(ctx, store); err != nil {
				log.Printf("db summary: %v", err)
			}
		}
	}
}

func fetchOnce(ctx context.Context, store *db.Store, httpClient *http.Client, cfg config.Config) error {
	sources := cfg.Fetcher.Sources()
	if len(sources) == 0 {
		return errors.New("fetcher url(s) is empty")
	}

	type fetchOnceStats struct {
		ok         int
		failed     int
		unchanged  int
		inserted   int
		already    int
		normalized int
	}

	start := time.Now()
	var sum fetchOnceStats

	var lastErr error
	for _, src := range sources {
		srcStart := time.Now()
		st, err := fetchOneSource(ctx, store, httpClient, cfg, src)
		srcDur := time.Since(srcStart).Round(time.Millisecond)
		if err != nil {
			lastErr = err
			sum.failed++
			log.Printf("fetch source summary: url=%s ok=0 dur=%s err=%v", src, srcDur, err)
			continue
		}
		sum.ok++
		if st.Unchanged {
			sum.unchanged++
			log.Printf("fetch source summary: url=%s unchanged=1 normalized=%d dur=%s", src, st.Normalized, srcDur)
		} else {
			already := 0
			if st.Normalized > st.Inserted {
				already = st.Normalized - st.Inserted
			}
			sum.already += already
			log.Printf(
				"fetch source summary: url=%s unchanged=0 normalized=%d inserted=%d already=%d dur=%s",
				src,
				st.Normalized,
				st.Inserted,
				already,
				srcDur,
			)
		}
		sum.inserted += st.Inserted
		sum.normalized += st.Normalized
	}

	if sum.ok > 0 {
		log.Printf(
			"fetch summary: sources=%d ok=%d failed=%d unchanged=%d inserted=%d already=%d normalized=%d dur=%s",
			len(sources),
			sum.ok,
			sum.failed,
			sum.unchanged,
			sum.inserted,
			sum.already,
			sum.normalized,
			time.Since(start).Round(time.Millisecond),
		)
		return nil
	}

	if lastErr == nil {
		lastErr = context.DeadlineExceeded
	}
	log.Printf("fetch summary: sources=%d ok=0 failed=%d dur=%s", len(sources), sum.failed, time.Since(start).Round(time.Millisecond))
	return lastErr
}

type fetchSourceStats struct {
	Inserted   int
	Normalized int
	Unchanged  bool
}

func fetchOneSource(ctx context.Context, store *db.Store, httpClient *http.Client, cfg config.Config, src string) (fetchSourceStats, error) {
	var stats fetchSourceStats
	src = strings.TrimSpace(src)
	if src == "" {
		return stats, errors.New("empty source url")
	}

	const normalizeVersion = "3"
	canonical := fetcher.CanonicalSource(src)
	id := sourceMetaID(canonical)
	hashKey := "source_hash:" + id
	verKey := "normalize_version:" + id
	totalKey := "source_total:" + id

	log.Printf("fetch start: %s", src)

	var lastErr error
	backoff := 2 * time.Second
	for attempt := 0; attempt <= cfg.Fetcher.MaxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return stats, ctx.Err()
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}

		b, hash, err := fetcher.Fetch(ctx, httpClient, src, time.Duration(cfg.Fetcher.TimeoutSeconds)*time.Second)
		if err != nil {
			lastErr = err
			continue
		}

		if prev, ok, err := store.GetMeta(ctx, hashKey); err == nil && ok && prev == hash {
			if ver, ok, err := store.GetMeta(ctx, verKey); err == nil && ok && ver == normalizeVersion {
				stats.Unchanged = true
				if total, ok, err := store.GetMeta(ctx, totalKey); err == nil && ok {
					if n, err := strconv.Atoi(strings.TrimSpace(total)); err == nil && n > 0 {
						stats.Normalized = n
					}
				}
				log.Printf("fetch unchanged: hash=%s", hash)
				return stats, nil
			}
		}

		seeds, err := fetcher.NormalizeJSON(b)
		if err != nil {
			lastErr = err
			continue
		}
		if len(seeds) == 0 {
			log.Printf("fetch normalize: 0 proxies")
		}
		n, err := store.UpsertProxies(ctx, seeds)
		if err != nil {
			lastErr = err
			continue
		}
		_ = store.SetMeta(context.Background(), hashKey, hash)
		_ = store.SetMeta(context.Background(), verKey, normalizeVersion)
		_ = store.SetMeta(context.Background(), totalKey, strconv.Itoa(len(seeds)))
		stats.Inserted = n
		stats.Normalized = len(seeds)
		log.Printf("fetch import: inserted=%d total=%d", n, len(seeds))
		return stats, nil
	}
	if lastErr == nil {
		lastErr = context.DeadlineExceeded
	}
	return stats, lastErr
}

func sourceMetaID(src string) string {
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:8])
}

func runHealthLoop(ctx context.Context, store *db.Store, mgr *pool.Manager, cfg config.Config) {
	checker := &pool.Checker{
		Store:       store,
		Manager:     mgr,
		CheckURL:    cfg.Health.CheckURL,
		CheckMode:   cfg.Health.CheckMode,
		Timeout:     time.Duration(cfg.Health.TimeoutSeconds) * time.Second,
		Concurrency: cfg.Health.Concurrency,
		InsecureTLS: cfg.Health.InsecureSkipVerify,
	}
	interval := time.Duration(cfg.Health.IntervalMinutes) * time.Minute
	if interval <= 0 {
		interval = 10 * time.Minute
	}

	if err := runHealthCycle(ctx, store, mgr, checker); err != nil {
		log.Printf("health: %v", err)
	}

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := runHealthCycle(ctx, store, mgr, checker); err != nil {
				log.Printf("health: %v", err)
			}
		}
	}
}

func runHealthOnce(ctx context.Context, store *db.Store, mgr *pool.Manager, cfg config.Config) error {
	checker := &pool.Checker{
		Store:       store,
		Manager:     mgr,
		CheckURL:    cfg.Health.CheckURL,
		CheckMode:   cfg.Health.CheckMode,
		Timeout:     time.Duration(cfg.Health.TimeoutSeconds) * time.Second,
		Concurrency: cfg.Health.Concurrency,
		InsecureTLS: cfg.Health.InsecureSkipVerify,
	}
	return runHealthCycle(ctx, store, mgr, checker)
}

type dbSummary struct {
	Total   int64
	Checked int64
	Alive   int64
	Stable  int64
	Valid   int64
	Status  map[string]int64
}

func readDBSummary(ctx context.Context, store *db.Store) (dbSummary, error) {
	var s dbSummary
	total, err := store.CountProxies(ctx)
	if err != nil {
		return s, err
	}
	checked, err := store.CountChecked(ctx)
	if err != nil {
		return s, err
	}
	byStatus, err := store.CountByStatus(ctx)
	if err != nil {
		return s, err
	}
	s.Total = total
	s.Checked = checked
	s.Status = byStatus
	s.Alive = byStatus[pool.StatusAlive]
	s.Stable = byStatus[pool.StatusStable]
	s.Valid = s.Alive + s.Stable
	return s, nil
}

func logDBSummary(ctx context.Context, store *db.Store) (dbSummary, error) {
	s, err := readDBSummary(ctx, store)
	if err != nil {
		return s, err
	}
	newCount := s.Status[pool.StatusNew]
	validPct := 0.0
	if s.Total > 0 {
		validPct = float64(s.Valid) * 100 / float64(s.Total)
	}
	log.Printf(
		"db proxies=%d checked=%d new=%d alive=%d stable=%d valid=%d(%.1f%%) status=%v",
		s.Total,
		s.Checked,
		newCount,
		s.Alive,
		s.Stable,
		s.Valid,
		validPct,
		s.Status,
	)
	return s, nil
}

func runHealthCycle(ctx context.Context, store *db.Store, mgr *pool.Manager, checker *pool.Checker) error {
	start := time.Now()
	pre, preErr := readDBSummary(ctx, store)

	stats, checkErr := checker.RunOnceWithStats(ctx)

	slowDeleted, err := store.DeleteSlowerThan(ctx, pool.MaxAllowedLatency)
	if err != nil {
		log.Printf("cleanup slow: %v", err)
		slowDeleted = 0
	}

	staleDeleted, err := mgr.CleanupNoSuccess(ctx, 24*time.Hour, time.Now())
	if err != nil {
		log.Printf("cleanup: %v", err)
		staleDeleted = 0
	}

	dbSum, err := logDBSummary(ctx, store)
	if err != nil {
		return err
	}

	successAvg := time.Duration(0)
	if stats.Success > 0 {
		successAvg = time.Duration(stats.SuccessLatencyTotalNS / stats.Success)
	}
	failureAvg := time.Duration(0)
	if stats.Failure > 0 {
		failureAvg = time.Duration(stats.FailureLatencyTotalNS / stats.Failure)
	}
	successMax := time.Duration(stats.SuccessLatencyMaxNS)
	failureMax := time.Duration(stats.FailureLatencyMaxNS)

	totalDeleted := stats.Deleted + slowDeleted + staleDeleted
	newCount := dbSum.Status[pool.StatusNew]
	deltaTotal := int64(0)
	deltaNew := int64(0)
	deltaAlive := int64(0)
	deltaStable := int64(0)
	deltaValid := int64(0)
	if preErr == nil {
		deltaTotal = dbSum.Total - pre.Total
		deltaNew = newCount - pre.Status[pool.StatusNew]
		deltaAlive = dbSum.Alive - pre.Alive
		deltaStable = dbSum.Stable - pre.Stable
		deltaValid = dbSum.Valid - pre.Valid
	}
	log.Printf(
		"health summary: targets=%d checked=%d ok=%d fail=%d lat_ok_avg=%s lat_ok_max=%s lat_fail_avg=%s lat_fail_max=%s deleted=%d(scorer=%d lat=%d fail=%d score=%d unk=%d slow=%d stale=%d) promote(alive=%d stable=%d) demote(new=%d alive=%d) pool(total=%d new=%d valid=%d) delta(total=%+d new=%+d alive=%+d stable=%+d valid=%+d) update_errs=%d dur=%s",
		stats.Targets,
		stats.Checked,
		stats.Success,
		stats.Failure,
		successAvg.Round(time.Millisecond),
		successMax.Round(time.Millisecond),
		failureAvg.Round(time.Millisecond),
		failureMax.Round(time.Millisecond),
		totalDeleted,
		stats.Deleted,
		stats.DeletedByLat,
		stats.DeletedByFailCount,
		stats.DeletedByScore,
		stats.DeletedByUnknown,
		slowDeleted,
		staleDeleted,
		stats.PromotedToAlive,
		stats.PromotedToStable,
		stats.DemotedToNew,
		stats.DemotedToAlive,
		dbSum.Total,
		newCount,
		dbSum.Valid,
		deltaTotal,
		deltaNew,
		deltaAlive,
		deltaStable,
		deltaValid,
		stats.UpdateErrors,
		time.Since(start).Round(time.Millisecond),
	)
	return checkErr
}

func signalContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan os.Signal, 2)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-ch
		cancel()
		<-ch
		os.Exit(1)
	}()
	return ctx, cancel
}

func setupLogging(path string) (func(), error) {
	if path == "" {
		log.SetFlags(log.LstdFlags | log.Lmicroseconds)
		return func() {}, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return func() {}, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return func() {}, err
	}
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.SetOutput(f)
	return func() { _ = f.Close() }, nil
}

func resolveDefaultConfigPath(given, defaultRel string) string {
	if given != defaultRel {
		return given
	}
	if _, err := os.Stat(given); err == nil {
		return given
	}
	found, ok := findUpwards(defaultRel, 10)
	if !ok {
		return given
	}
	return found
}

func findUpwards(rel string, maxLevels int) (string, bool) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", false
	}
	dir := cwd
	for i := 0; i <= maxLevels; i++ {
		candidate := filepath.Join(dir, rel)
		if _, err := os.Stat(candidate); err == nil {
			return candidate, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", false
}

func findRepoRoot(start string) string {
	dir := start
	for i := 0; i < 15; i++ {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return start
}

func resolvePath(root, p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(root, p)
}

func resolveFetcherURL(root, src string) string {
	if src == "" {
		return src
	}
	if strings.HasPrefix(src, "file://") {
		path := strings.TrimPrefix(src, "file://")
		if path == "" || filepath.IsAbs(path) {
			return src
		}
		return "file://" + filepath.Join(root, path)
	}
	if strings.Contains(src, "://") {
		return src
	}
	if filepath.IsAbs(src) {
		return src
	}
	return filepath.Join(root, src)
}
