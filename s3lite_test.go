package s3lite_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/atmin/s3lite"
	_ "modernc.org/sqlite"
)

func TestSQLiteDriverSmoke(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var n int
	if err := db.QueryRow("SELECT 1").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1, got %d", n)
	}
}

func TestOpenCreatesFile(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	db, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var n int
	if err := db.QueryRowContext(ctx, "SELECT 1").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("expected 1, got %d", n)
	}
}

func TestOpenWALMode(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	db, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "wal" {
		t.Fatalf("expected wal, got %s", mode)
	}
}

// TestConfigPragmas: Synchronous and TxLock reach every writer connection —
// observed through SQLite itself, not the DSN string. With TxLock "immediate"
// a bare Begin takes the write lock at BEGIN, so a second handle's BEGIN
// IMMEDIATE fails busy while the transaction is open.
func TestConfigPragmas(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	// Lowercase on purpose: values are case-insensitive and normalized.
	db, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path, Synchronous: "full", TxLock: "immediate"})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var level int
	if err := db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&level); err != nil {
		t.Fatal(err)
	}
	if level != 2 { // 2 = FULL
		t.Fatalf("PRAGMA synchronous = %d, want 2 (FULL)", level)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	raw, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(1)")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.ExecContext(ctx, "BEGIN IMMEDIATE"); err == nil {
		t.Fatal("BEGIN IMMEDIATE on a second connection succeeded — the open Begin holds no write lock, so _txlock=immediate did not apply")
	}
}

// TestConfigPragmasDefault pins the deferred default: without TxLock, a bare
// Begin holds no write lock, so a second connection's BEGIN IMMEDIATE works.
func TestConfigPragmasDefault(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	db, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var level int
	if err := db.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&level); err != nil {
		t.Fatal(err)
	}
	if level != 1 { // 1 = NORMAL
		t.Fatalf("PRAGMA synchronous = %d, want 1 (NORMAL)", level)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	raw, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(1)")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatalf("BEGIN IMMEDIATE alongside a deferred Begin: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
}

// TestConfigPragmasInvalid: a typo fails Open with the field named, before
// any file or replica work happens.
func TestConfigPragmasInvalid(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		field string
		cfg   s3lite.Config
	}{
		{"Synchronous", s3lite.Config{LocalPath: "x", Synchronous: "TOTAL"}},
		{"TxLock", s3lite.Config{LocalPath: "x", TxLock: "eventually"}},
	} {
		_, err := s3lite.Open(ctx, tc.cfg)
		if err == nil || !strings.Contains(err.Error(), tc.field) {
			t.Fatalf("Open with bad %s = %v, want an error naming the field", tc.field, err)
		}
	}
}

func TestOpenReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	db, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()

	db2, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path})
	if err != nil {
		t.Fatal(err)
	}
	db2.Close()
}

func TestOpenEmptyPathError(t *testing.T) {
	_, err := s3lite.Open(context.Background(), s3lite.Config{})
	if err == nil {
		t.Fatal("expected error for empty LocalPath")
	}
}

func TestMigrationsCreateSchema(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: path,
		Migrations: []string{
			`CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('hello')`); err != nil {
		t.Fatal(err)
	}
	var name string
	if err := db.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "hello" {
		t.Fatalf("expected hello, got %s", name)
	}
}

func TestMigrationsIdempotent(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")
	migrations := []string{
		`CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)`,
	}

	db, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path, Migrations: migrations})
	if err != nil {
		t.Fatal(err)
	}
	db.Close()

	db2, err := s3lite.Open(ctx, s3lite.Config{LocalPath: path, Migrations: migrations})
	if err != nil {
		t.Fatal(err)
	}
	db2.Close()
}

func TestBadMigrationReturnsError(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	_, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath:  path,
		Migrations: []string{`THIS IS NOT SQL`},
	})
	if err == nil {
		t.Fatal("expected error for bad migration")
	}
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("file should still exist after failed migration, got: %v", statErr)
	}
}

func TestMigrationsRunInOrder(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	// If migrations ran out of order, the INSERT would fail because the table
	// wouldn't exist yet.
	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: path,
		Migrations: []string{
			`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`,
			`INSERT INTO items (name) VALUES ('seed')`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var name string
	if err := db.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "seed" {
		t.Fatalf("expected seed, got %s", name)
	}
}

func TestMigrationErrorWrapsIndex(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "test.sqlite3")

	_, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: path,
		Migrations: []string{
			`CREATE TABLE items (id INTEGER PRIMARY KEY)`,
			`THIS IS NOT SQL`,
		},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "migration 1") {
		t.Errorf("error should identify failing migration by index, got: %v", err)
	}
}

func TestBackupToFileReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "test.sqlite3")
	replicaDir := t.TempDir()

	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: dbPath,
		BackupTo:  "file://" + replicaDir,
		Migrations: []string{
			`CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('hello')`); err != nil {
		t.Fatal(err)
	}

	// Poll for LTX files (litestream writes asynchronously).
	deadline := time.Now().Add(5 * time.Second)
	for {
		matches, _ := filepath.Glob(filepath.Join(replicaDir, "ltx", "0", "*.ltx"))
		if len(matches) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for litestream to write LTX files")
		}
		time.Sleep(100 * time.Millisecond)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReplicationStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// A replicated sole writer (file:// BackupTo): once a synchronous Sync has
	// caught the replica up, the status reads healthy — replicating, a recent
	// sync, matched tips, no error.
	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: filepath.Join(t.TempDir(), "test.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Migrations: []string{
			`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('hello')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	st := db.ReplicationStatus()
	if !st.Replicating {
		t.Error("a file:// writer should report Replicating")
	}
	if st.LastSyncAt.IsZero() {
		t.Error("LastSyncAt is zero after a successful Sync")
	}
	if st.LastError != "" {
		t.Errorf("LastError = %q, want empty after a clean sync", st.LastError)
	}
	if st.LocalTXID == 0 {
		t.Error("LocalTXID is zero after a committed write")
	}
	if st.RemoteTXID != st.LocalTXID || !st.InSync {
		t.Errorf("after Sync want caught up: local=%d remote=%d inSync=%v",
			st.LocalTXID, st.RemoteTXID, st.InSync)
	}
}

func TestReplicationStatusUnreplicated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// An unreplicated sole writer (no BackupTo) runs no replication store, so
	// there is nothing to report — Replicating is false and every field zero.
	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath:  filepath.Join(t.TempDir(), "test.sqlite3"),
		Migrations: []string{`CREATE TABLE items (id INTEGER PRIMARY KEY)`},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	if st := db.ReplicationStatus(); st != (s3lite.ReplicationStatus{}) {
		t.Errorf("unreplicated writer reports %+v, want the zero value", st)
	}
}

func TestCustomLoggerGatesLitestreamInfo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	buf := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	dbPath := filepath.Join(t.TempDir(), "test.sqlite3")
	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: dbPath,
		BackupTo:  "file://" + t.TempDir(),
		Logger:    logger,
		Migrations: []string{
			`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('hello')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// litestream's per-interval "replica sync" INFO is gated to WARN+, so it must
	// not reach the application log even though a real sync just ran.
	out := buf.String()
	if strings.Contains(out, "replica sync") {
		t.Fatalf("litestream INFO chatter leaked into the application log:\n%s", out)
	}
}

// lockedBuffer is bytes.Buffer with a mutex — litestream writes from a
// background goroutine so the test's reader and the writer race otherwise.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestBackupBadSchemeError(t *testing.T) {
	ctx := context.Background()
	_, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: filepath.Join(t.TempDir(), "test.sqlite3"),
		BackupTo:  "ftp://some/path",
	})
	if err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
}

func TestRestoreRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	root := t.TempDir()
	replicaDir := filepath.Join(root, "replica")
	replicaURL := "file://" + replicaDir

	db1Path := filepath.Join(root, "db1.sqlite3")
	db1, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: db1Path,
		BackupTo:  replicaURL,
		Migrations: []string{
			`CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('hello')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// Restore into DB2 and verify row is present.
	db2Path := filepath.Join(root, "db2.sqlite3")
	db2, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath:   db2Path,
		RestoreFrom: replicaURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "hello" {
		t.Fatalf("expected hello, got %s", name)
	}
}

func TestCloseIsDurableWithoutExplicitSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	root := t.TempDir()
	replicaURL := "file://" + filepath.Join(root, "replica")

	// Short-lived process: open, insert, close — no Sync, no periodic tick.
	db1, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: filepath.Join(root, "db1.sqlite3"),
		BackupTo:  replicaURL,
		Migrations: []string{
			`CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('durable')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A fresh instance restoring from that replica must see the row.
	db2, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath:   filepath.Join(root, "db2.sqlite3"),
		RestoreFrom: replicaURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatalf("row not replicated by Close: %v", err)
	}
	if name != "durable" {
		t.Fatalf("expected durable, got %s", name)
	}
}

func TestRestoreFromEmptyReplicaSucceeds(t *testing.T) {
	ctx := context.Background()
	emptyDir := t.TempDir()

	db, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath:   filepath.Join(t.TempDir(), "db.sqlite3"),
		RestoreFrom: "file://" + emptyDir,
	})
	if err != nil {
		t.Fatalf("expected success for empty replica, got: %v", err)
	}
	db.Close()
}

func TestRestoreSkippedWhenLocalExists(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dbPath := filepath.Join(root, "db.sqlite3")

	// Pre-create the file with marker content.
	if err := os.WriteFile(dbPath, []byte("marker"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Open with RestoreFrom pointing at an empty dir — restore should be skipped.
	// The open will fail (not a valid SQLite file) but the file must be untouched.
	s3lite.Open(ctx, s3lite.Config{ //nolint:errcheck
		LocalPath:   dbPath,
		RestoreFrom: "file://" + t.TempDir(),
	})

	content, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "marker" {
		t.Fatal("restore clobbered existing local file")
	}
}

func TestOpenRefusedLeaseIsLeaseExistsError(t *testing.T) {
	// A caller outside the module cannot import the copy of litestream, so the
	// error of a refused Open must be nameable as an s3lite type. The fake bucket is
	// empty, and its lock.json holds a live lease of another owner.
	expires := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/lock.json"):
			body, err := json.Marshal(map[string]any{"generation": 1, "expires_at": expires, "owner": "other"})
			if err != nil {
				t.Error(err)
			}
			w.Header().Set("ETag", `"held"`)
			_, _ = w.Write(body)
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` +
				`<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusNotImplemented)
		}
	}))
	defer bucket.Close()

	db, err := s3lite.Open(context.Background(), s3lite.Config{
		LocalPath: filepath.Join(t.TempDir(), "writer.sqlite3"),
		BackupTo:  "s3://bucket/db",
		S3: s3lite.S3Config{
			Endpoint: bucket.URL, Region: "us-east-1",
			AccessKeyID: "access-key", SecretAccessKey: "secret-key",
		},
		Role:   s3lite.RoleWriter,
		Logger: slog.New(slog.DiscardHandler),
	})
	if err == nil {
		db.Close()
		t.Fatal("Open took a lease that another owner holds")
	}
	var held *s3lite.LeaseExistsError
	if !errors.As(err, &held) {
		t.Fatalf("Open = %v, want a *s3lite.LeaseExistsError", err)
	}
	if held.Owner != "other" || !held.ExpiresAt.Equal(expires) {
		t.Fatalf("LeaseExistsError = %+v, want the owner other until %v", held, expires)
	}

	// The other names of the lease are s3lite names too. A refused lease is not a
	// lost one.
	if errors.Is(err, s3lite.ErrLeaseNotHeld) {
		t.Fatalf("Open = %v, which wraps ErrLeaseNotHeld", err)
	}
	if lease := (s3lite.Lease{Owner: held.Owner, ExpiresAt: held.ExpiresAt}); lease.IsExpired() {
		t.Fatal("the held lease reads as expired")
	}
}

func TestRoleString(t *testing.T) {
	// Role values render by name in logs and errors; an unknown value must still
	// print something identifying rather than a bare integer.
	for _, tc := range []struct {
		role s3lite.Role
		want string
	}{
		{s3lite.RoleAuto, "RoleAuto"},
		{s3lite.RoleWriter, "RoleWriter"},
		{s3lite.RoleFollower, "RoleFollower"},
		{s3lite.Role(99), "Role(99)"},
	} {
		if got := tc.role.String(); got != tc.want {
			t.Errorf("Role(%d).String() = %q, want %q", int(tc.role), got, tc.want)
		}
	}
}
