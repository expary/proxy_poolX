package db

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestUpsertProxies_UpdatesCountryForExisting(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "proxy_pool.db")

	store, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	n, err := store.UpsertProxies(ctx, []ProxySeed{{IP: "1.2.3.4", Port: 8080, Type: "http"}})
	if err != nil {
		t.Fatalf("UpsertProxies: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 insert, got %d", n)
	}

	n, err = store.UpsertProxies(ctx, []ProxySeed{{IP: "1.2.3.4", Port: 8080, Type: "http", Country: "US"}})
	if err != nil {
		t.Fatalf("UpsertProxies (update): %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 inserts for existing proxy, got %d", n)
	}

	var country sql.NullString
	if err := store.db.QueryRowContext(ctx, `SELECT country FROM proxies WHERE ip=? AND port=? AND type=?;`, "1.2.3.4", 8080, "http").Scan(&country); err != nil {
		t.Fatalf("select country: %v", err)
	}
	if !country.Valid || country.String != "US" {
		t.Fatalf("expected country US, got %+v", country)
	}
}
