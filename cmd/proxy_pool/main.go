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

	router := server.Router{}
	if r, err := server.LoadRouter(cfg.Rules.Path); err == nil {
		router = r
	} else {
		log.Printf("load rules failed (%s): %v; using defaults", cfg.Rules.Path, err)
	}

	httpClient := &http.Client{Timeout: time.Duration(cfg.Fetcher.TimeoutSeconds) * time.Second}

	log.Printf("db=%s listen=%s mode=%s fetch_urls=%s", cfg.Database.Path, cfg.Proxy.Listen, mode, strings.Join(cfg.Fetcher.Sources(), ","))

	if err := fetchOnce(ctx, store, httpClient, cfg); err != nil {
		log.Printf("fetch once: %v", err)
	}
	if err := logDBSummary(ctx, store); err != nil {
		log.Printf("db summary: %v", err)
	}

	switch mode {
	case "oneshot":
		if err := runHealthOnce(ctx, store, mgr, cfg); err != nil {
			log.Printf("health once: %v", err)
		}
		if err := logDBSummary(ctx, store); err != nil {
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
		ListenAddr:     cfg.Proxy.Listen,
		Username:       cfg.Auth.Username,
		Password:       cfg.Auth.Password,
		Router:         router,
		Pool:           mgr,
		RetryOnFailure: cfg.Proxy.RetryOnFailure,
		MaxAttempts:    cfg.Proxy.MaxAttempts,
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
		}
	}
}

func fetchOnce(ctx context.Context, store *db.Store, httpClient *http.Client, cfg config.Config) error {
	sources := cfg.Fetcher.Sources()
	if len(sources) == 0 {
		return errors.New("fetcher url(s) is empty")
	}

	var lastErr error
	var ok bool
	for _, src := range sources {
		if err := fetchOneSource(ctx, store, httpClient, cfg, src); err != nil {
			lastErr = err
			log.Printf("fetch source failed (%s): %v", src, err)
			continue
		}
		ok = true
	}
	if ok {
		return nil
	}
	if lastErr == nil {
		lastErr = context.DeadlineExceeded
	}
	return lastErr
}

func fetchOneSource(ctx context.Context, store *db.Store, httpClient *http.Client, cfg config.Config, src string) error {
	src = strings.TrimSpace(src)
	if src == "" {
		return errors.New("empty source url")
	}

	const normalizeVersion = "3"
	canonical := fetcher.CanonicalSource(src)
	id := sourceMetaID(canonical)
	hashKey := "source_hash:" + id
	verKey := "normalize_version:" + id

	log.Printf("fetch start: %s", src)

	var lastErr error
	backoff := 2 * time.Second
	for attempt := 0; attempt <= cfg.Fetcher.MaxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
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
				log.Printf("fetch unchanged: hash=%s", hash)
				return nil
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
		log.Printf("fetch import: inserted=%d total=%d", n, len(seeds))
		return nil
	}
	if lastErr == nil {
		lastErr = context.DeadlineExceeded
	}
	return lastErr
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

	if err := checker.RunOnce(ctx); err != nil {
		log.Printf("health: %v", err)
	}
	if n, err := store.DeleteSlowerThan(ctx, pool.MaxAllowedLatency); err != nil {
		log.Printf("cleanup slow: %v", err)
	} else if n > 0 {
		log.Printf("cleanup slow: deleted=%d (>%s)", n, pool.MaxAllowedLatency)
	}
	_ = logDBSummary(ctx, store)

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := checker.RunOnce(ctx); err != nil {
				log.Printf("health: %v", err)
			}
			if n, err := store.DeleteSlowerThan(ctx, pool.MaxAllowedLatency); err != nil {
				log.Printf("cleanup slow: %v", err)
			} else if n > 0 {
				log.Printf("cleanup slow: deleted=%d (>%s)", n, pool.MaxAllowedLatency)
			}
			_ = logDBSummary(ctx, store)
			if _, err := mgr.CleanupNoSuccess(ctx, 24*time.Hour, time.Now()); err != nil {
				log.Printf("cleanup: %v", err)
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
	if err := checker.RunOnce(ctx); err != nil {
		return err
	}
	_, _ = store.DeleteSlowerThan(ctx, pool.MaxAllowedLatency)
	_, _ = mgr.CleanupNoSuccess(ctx, 24*time.Hour, time.Now())
	return nil
}

func logDBSummary(ctx context.Context, store *db.Store) error {
	total, err := store.CountProxies(ctx)
	if err != nil {
		return err
	}
	checked, err := store.CountChecked(ctx)
	if err != nil {
		return err
	}
	byStatus, err := store.CountByStatus(ctx)
	if err != nil {
		return err
	}
	log.Printf("db proxies=%d checked=%d status=%v", total, checked, byStatus)
	return nil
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
