package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
}

type Proxy struct {
	ID            int64
	IP            string
	Port          int
	Type          string
	Country       sql.NullString
	Score         int
	LatencyMS     sql.NullFloat64
	SuccessCount  int
	FailCount     int
	SuccessStreak int
	Status        string
	LastCheck     sql.NullTime
	LastUsed      sql.NullTime
	LastSuccess   sql.NullTime
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type ProxySeed struct {
	IP      string
	Port    int
	Type    string
	Country string
}

type ListFilter struct {
	Status      string
	MinScore    int
	ProxyType   string
	MaxLatency  time.Duration
	Limit       int
	PreferAlive bool
}

func Open(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("db path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.Exec(`PRAGMA journal_mode=WAL;`); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := db.Exec(`PRAGMA busy_timeout=5000;`); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Init(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS proxies (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			ip TEXT NOT NULL,
			port INTEGER NOT NULL,
			type TEXT NOT NULL,
			country TEXT,

			score INTEGER DEFAULT 100,
			latency_ms REAL,

			success_count INTEGER DEFAULT 0,
			fail_count INTEGER DEFAULT 0,
			success_streak INTEGER DEFAULT 0,

			status TEXT DEFAULT 'new',
			last_check DATETIME,
			last_used DATETIME,
			last_success DATETIME,

			created_at DATETIME NOT NULL DEFAULT (CURRENT_TIMESTAMP),
			updated_at DATETIME NOT NULL DEFAULT (CURRENT_TIMESTAMP),

			UNIQUE(ip, port, type)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_proxies_status_score ON proxies(status, score);`,
		`CREATE INDEX IF NOT EXISTS idx_proxies_type ON proxies(type);`,
		`CREATE INDEX IF NOT EXISTS idx_proxies_last_success ON proxies(last_success);`,
		`CREATE TABLE IF NOT EXISTS meta (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL,
			updated_at DATETIME NOT NULL DEFAULT (CURRENT_TIMESTAMP)
		);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) UpsertProxies(ctx context.Context, seeds []ProxySeed) (inserted int, err error) {
	if len(seeds) == 0 {
		return 0, nil
	}
	insertStmt := `INSERT OR IGNORE INTO proxies(ip, port, type, country, status, updated_at) VALUES(?, ?, ?, NULLIF(?, ''), 'new', CURRENT_TIMESTAMP);`
	updateCountryStmt := `UPDATE proxies
		SET country=COALESCE(NULLIF(?, ''), country), updated_at=CURRENT_TIMESTAMP
		WHERE ip=? AND port=? AND type=? AND (country IS NULL OR trim(country)='');`
	for _, seed := range seeds {
		res, e := s.db.ExecContext(ctx, insertStmt, seed.IP, seed.Port, seed.Type, seed.Country)
		if e != nil {
			return 0, e
		}
		ra, _ := res.RowsAffected()
		if ra > 0 {
			inserted++
		}

		if strings.TrimSpace(seed.Country) != "" {
			if _, e := s.db.ExecContext(ctx, updateCountryStmt, seed.Country, seed.IP, seed.Port, seed.Type); e != nil {
				return 0, e
			}
		}
	}
	return inserted, nil
}

func (s *Store) GetProxyByID(ctx context.Context, id int64) (Proxy, error) {
	var p Proxy
	row := s.db.QueryRowContext(ctx, `SELECT id, ip, port, type, country, score, latency_ms, success_count, fail_count, success_streak, status, last_check, last_used, last_success, created_at, updated_at FROM proxies WHERE id=?;`, id)
	if err := row.Scan(&p.ID, &p.IP, &p.Port, &p.Type, &p.Country, &p.Score, &p.LatencyMS, &p.SuccessCount, &p.FailCount, &p.SuccessStreak, &p.Status, &p.LastCheck, &p.LastUsed, &p.LastSuccess, &p.CreatedAt, &p.UpdatedAt); err != nil {
		return Proxy{}, err
	}
	return p, nil
}

func (s *Store) ListProxies(ctx context.Context, f ListFilter) ([]Proxy, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 500
	}

	where := "1=1"
	var args []any
	if f.Status != "" {
		where += " AND status=?"
		args = append(args, f.Status)
	}
	if f.MinScore > 0 {
		where += " AND score>=?"
		args = append(args, f.MinScore)
	}
	if f.ProxyType != "" {
		where += " AND type=?"
		args = append(args, f.ProxyType)
	}
	if f.MaxLatency > 0 {
		where += " AND latency_ms IS NOT NULL AND latency_ms<=?"
		args = append(args, float64(f.MaxLatency.Milliseconds()))
	}

	orderBy := "score DESC"
	if f.PreferAlive {
		orderBy = "CASE status WHEN 'alive' THEN 0 WHEN 'stable' THEN 0 ELSE 1 END, score DESC"
	}

	q := fmt.Sprintf(`SELECT id, ip, port, type, country, score, latency_ms, success_count, fail_count, success_streak, status, last_check, last_used, last_success, created_at, updated_at
		FROM proxies WHERE %s ORDER BY %s LIMIT %d;`, where, orderBy, limit)

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []Proxy
	for rows.Next() {
		var p Proxy
		if err := rows.Scan(&p.ID, &p.IP, &p.Port, &p.Type, &p.Country, &p.Score, &p.LatencyMS, &p.SuccessCount, &p.FailCount, &p.SuccessStreak, &p.Status, &p.LastCheck, &p.LastUsed, &p.LastSuccess, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) UpdateProxyStats(ctx context.Context, p Proxy) error {
	_, err := s.db.ExecContext(ctx, `UPDATE proxies
		SET score=?, latency_ms=?, success_count=?, fail_count=?, success_streak=?, status=?, last_check=?, last_used=?, last_success=?, updated_at=CURRENT_TIMESTAMP
		WHERE id=?;`,
		p.Score, p.LatencyMS, p.SuccessCount, p.FailCount, p.SuccessStreak, p.Status,
		nullTimeArg(p.LastCheck), nullTimeArg(p.LastUsed), nullTimeArg(p.LastSuccess),
		p.ID,
	)
	return err
}

func (s *Store) TouchLastUsed(ctx context.Context, id int64, at time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE proxies SET last_used=?, updated_at=CURRENT_TIMESTAMP WHERE id=?;`, at, id)
	return err
}

func (s *Store) DeleteProxy(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM proxies WHERE id=?;`, id)
	return err
}

func (s *Store) DeleteNoSuccessSince(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM proxies WHERE (last_success IS NULL OR last_success < ?) AND created_at < ?;`, cutoff, cutoff)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) DeleteSlowerThan(ctx context.Context, maxLatency time.Duration) (int64, error) {
	if maxLatency <= 0 {
		return 0, nil
	}
	ms := float64(maxLatency.Milliseconds())
	res, err := s.db.ExecContext(ctx, `DELETE FROM proxies WHERE latency_ms IS NOT NULL AND latency_ms > ?;`, ms)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (s *Store) CountProxies(ctx context.Context) (int64, error) {
	var n int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM proxies;`).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func (s *Store) CountChecked(ctx context.Context) (int64, error) {
	var n int64
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM proxies WHERE last_check IS NOT NULL;`).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func (s *Store) CountByStatus(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM proxies GROUP BY status;`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]int64)
	for rows.Next() {
		var status string
		var n int64
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		out[status] = n
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetMeta(ctx context.Context, key string) (string, bool, error) {
	var v string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key=?;`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return v, true, nil
}

func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO meta(key, value, updated_at) VALUES(?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=CURRENT_TIMESTAMP;`, key, value)
	return err
}

func nullTimeArg(nt sql.NullTime) any {
	if nt.Valid {
		return nt.Time
	}
	return nil
}
