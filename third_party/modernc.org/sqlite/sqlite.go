package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

func init() {
	sql.Register("sqlite", &Driver{})
}

// Driver is a minimal database/sql driver that shells out to the system
// `sqlite3` binary. It exists to keep this repo self-contained in restricted
// environments and is not intended for high-throughput use.
type Driver struct{}

func (d *Driver) Open(name string) (driver.Conn, error) {
	if name == "" {
		return nil, errors.New("sqlite: empty db name")
	}
	return &Conn{path: name}, nil
}

type Conn struct {
	path string
}

func (c *Conn) Prepare(query string) (driver.Stmt, error) { return &Stmt{conn: c, query: query}, nil }
func (c *Conn) Close() error                              { return nil }
func (c *Conn) Begin() (driver.Tx, error) {
	return nil, errors.New("sqlite: transactions not supported")
}

func (c *Conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	sqlText, err := bindNamed(query, args)
	if err != nil {
		return nil, err
	}

	// Get changes() for RowsAffected without requiring sqlite3 API bindings.
	sqlText = strings.TrimSpace(sqlText)
	if !strings.HasSuffix(sqlText, ";") {
		sqlText += ";"
	}
	sqlText += " SELECT changes();"

	out, err := runSQLite3(ctx, c.path, false, sqlText)
	if err != nil {
		return nil, err
	}
	out = strings.TrimSpace(out)
	ra, _ := strconv.ParseInt(lastLine(out), 10, 64)
	return Result{rowsAffected: ra}, nil
}

func (c *Conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	sqlText, err := bindNamed(query, args)
	if err != nil {
		return nil, err
	}
	out, err := runSQLite3(ctx, c.path, true, sqlText)
	if err != nil {
		return nil, err
	}
	return parseRows(out)
}

func (c *Conn) Exec(query string, args []driver.Value) (driver.Result, error) {
	nv := make([]driver.NamedValue, 0, len(args))
	for i, v := range args {
		nv = append(nv, driver.NamedValue{Ordinal: i + 1, Value: v})
	}
	return c.ExecContext(context.Background(), query, nv)
}

func (c *Conn) Query(query string, args []driver.Value) (driver.Rows, error) {
	nv := make([]driver.NamedValue, 0, len(args))
	for i, v := range args {
		nv = append(nv, driver.NamedValue{Ordinal: i + 1, Value: v})
	}
	return c.QueryContext(context.Background(), query, nv)
}

type Stmt struct {
	conn  *Conn
	query string
}

func (s *Stmt) Close() error { return nil }
func (s *Stmt) NumInput() int {
	// Unknown; let database/sql validate if needed.
	return -1
}
func (s *Stmt) Exec(args []driver.Value) (driver.Result, error) { return s.conn.Exec(s.query, args) }
func (s *Stmt) Query(args []driver.Value) (driver.Rows, error)  { return s.conn.Query(s.query, args) }
func (s *Stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}
func (s *Stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type Result struct{ rowsAffected int64 }

func (r Result) LastInsertId() (int64, error) {
	return 0, errors.New("sqlite: LastInsertId not supported")
}
func (r Result) RowsAffected() (int64, error) { return r.rowsAffected, nil }

type Rows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *Rows) Columns() []string { return append([]string(nil), r.cols...) }
func (r *Rows) Close() error      { return nil }
func (r *Rows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	row := r.data[r.idx]
	r.idx++
	copy(dest, row)
	return nil
}

func runSQLite3(ctx context.Context, dbPath string, header bool, sqlText string) (string, error) {
	args := []string{
		"-batch",
		"-bail",
		"-cmd", ".timeout 5000",
		"-separator", "\t",
		"-nullvalue", `\N`,
	}
	if header {
		args = append(args, "-header")
	} else {
		args = append(args, "-noheader")
	}
	args = append(args, dbPath, sqlText)
	cmd := exec.CommandContext(ctx, "sqlite3", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("sqlite3: %s", msg)
	}
	return stdout.String(), nil
}

func parseRows(out string) (*Rows, error) {
	out = strings.TrimRight(out, "\n")
	if out == "" {
		return &Rows{cols: []string{}, data: nil}, nil
	}
	lines := strings.Split(out, "\n")
	if len(lines) == 0 {
		return &Rows{cols: []string{}, data: nil}, nil
	}
	cols := strings.Split(lines[0], "\t")
	data := make([][]driver.Value, 0, len(lines)-1)
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		row := make([]driver.Value, len(cols))
		for i := range cols {
			var raw string
			if i < len(fields) {
				raw = fields[i]
			}
			row[i] = parseValue(cols[i], raw)
		}
		data = append(data, row)
	}
	return &Rows{cols: cols, data: data}, nil
}

func parseValue(col, raw string) driver.Value {
	if raw == `\N` {
		return nil
	}
	col = strings.ToLower(strings.TrimSpace(col))
	switch col {
	case "id", "port", "score", "success_count", "fail_count", "success_streak":
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return v
		}
	case "latency_ms":
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	case "last_check", "last_used", "last_success", "created_at", "updated_at":
		if t, err := parseSQLiteTime(raw); err == nil {
			return t
		}
	}
	return raw
}

func parseSQLiteTime(s string) (time.Time, error) {
	// SQLite CURRENT_TIMESTAMP uses "YYYY-MM-DD HH:MM:SS" in UTC.
	if t, err := time.Parse("2006-01-02 15:04:05", s); err == nil {
		return t, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("bad time: %q", s)
}

func lastLine(s string) string {
	if s == "" {
		return ""
	}
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		return strings.TrimSpace(s[i+1:])
	}
	return strings.TrimSpace(s)
}

func bindNamed(query string, args []driver.NamedValue) (string, error) {
	if len(args) == 0 {
		return query, nil
	}
	// Ensure args ordered by ordinal.
	ordered := make([]driver.NamedValue, len(args))
	copy(ordered, args)
	for i := 0; i < len(ordered)-1; i++ {
		for j := i + 1; j < len(ordered); j++ {
			if ordered[j].Ordinal < ordered[i].Ordinal {
				ordered[i], ordered[j] = ordered[j], ordered[i]
			}
		}
	}

	var b strings.Builder
	b.Grow(len(query) + len(args)*8)
	inSingle := false
	argIdx := 0
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if ch == '\'' {
			// Handle escaped '' inside strings.
			if inSingle && i+1 < len(query) && query[i+1] == '\'' {
				b.WriteByte(ch)
				b.WriteByte(ch)
				i++
				continue
			}
			inSingle = !inSingle
			b.WriteByte(ch)
			continue
		}
		if ch == '?' && !inSingle {
			if argIdx >= len(ordered) {
				return "", errors.New("sqlite: not enough args for placeholders")
			}
			b.WriteString(literal(ordered[argIdx].Value))
			argIdx++
			continue
		}
		b.WriteByte(ch)
	}
	if argIdx != len(ordered) {
		return "", errors.New("sqlite: too many args for placeholders")
	}
	return b.String(), nil
}

func literal(v any) string {
	switch t := v.(type) {
	case nil:
		return "NULL"
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		if t {
			return "1"
		}
		return "0"
	case time.Time:
		return "'" + t.UTC().Format("2006-01-02 15:04:05") + "'"
	case []byte:
		return "'" + escapeString(string(t)) + "'"
	case string:
		return "'" + escapeString(t) + "'"
	default:
		return "'" + escapeString(fmt.Sprintf("%v", v)) + "'"
	}
}

func escapeString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
