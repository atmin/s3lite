package s3lite

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// These tests pin the connector's promise that "a query with a deadline is not
// stuck behind a long-running swap" (rlock): a promote/refresh restore can hold the
// swap gate for however long a full S3 restore takes, and a caller-bounded Connect
// must honour its context instead of queueing behind it.

// TestBuildDSN pins the rendered connection strings: the defaults must stay
// bit-identical to the pre-configurable era, the configured pragmas land only
// on the writer, a follower stays pure query_only, and a replicated writer —
// and only a replicated writer — disables SQLite's autocheckpoint (litestream
// owns checkpointing; an application checkpoint racing litestream's lazy init
// is the crash-reacquire rewind, INVARIANTS.md #9).
func TestBuildDSN(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		readOnly, replicated          bool
		synchronous, txlock, wantTail string
	}{
		{"writer defaults", false, false, "", "",
			"&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"},
		{"writer configured", false, false, "FULL", "immediate",
			"&_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)"},
		{"replicated writer never self-checkpoints", false, true, "", "",
			"&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=wal_autocheckpoint(0)"},
		{"follower ignores pragmas", true, true, "FULL", "immediate",
			"&_pragma=query_only(1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := "db?_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)" + tc.wantTail
			if got := buildDSN("db", tc.readOnly, tc.synchronous, tc.txlock, tc.replicated); got != want {
				t.Fatalf("buildDSN = %q\nwant %q", got, want)
			}
		})
	}
}

// TestOpenRefusesAURIMetaCharacterInLocalPath: a LocalPath holding a character
// SQLite reads as URI syntax is refused, with the character named, and nothing is
// created. No directory is made here — the verdict comes from the path alone,
// which is what lets it hold on Windows, where '?' cannot name a directory.
func TestOpenRefusesAURIMetaCharacterInLocalPath(t *testing.T) {
	for _, tc := range []struct{ name, dir, char string }{
		{"hash", "my#db", "#"},
		{"question", "my?db", "?"},
		{"percent", "my%db", "%"},
		{"percent escape", "my%2Fdb", "%"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			local := filepath.Join(root, tc.dir, "test.sqlite3")
			db, err := Open(context.Background(), Config{LocalPath: local})
			if err == nil {
				_ = db.Close()
				t.Fatalf("Open(%q) succeeded; it must refuse a path holding %q", local, tc.char)
			}
			if !strings.Contains(err.Error(), tc.char) {
				t.Errorf("Open(%q) refused with %q, which does not name %q", local, err, tc.char)
			}
			if db != nil {
				t.Errorf("Open(%q) refused it and still returned a DB", local)
			}
			// A refusal moves no bytes, least of all to the truncated path.
			var found []string
			if err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !d.IsDir() {
					found = append(found, strings.TrimPrefix(p, root))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(found) != 0 {
				t.Errorf("a refused Open left %q behind", found)
			}
		})
	}
}

// TestOpenOpensTheFileLocalPathNames: the golden path, plus the reason the check
// exists. Characters that are legal in a filename and mean something in a URI have
// to reach SQLite as themselves, and two paths differing only after the character
// the DSN used to truncate at must not resolve to one database.
func TestOpenOpensTheFileLocalPathNames(t *testing.T) {
	root := t.TempDir()
	if err := checkLocalPath(root); err != nil {
		t.Skipf("this machine's temp directory is itself refused: %v", err)
	}
	openAt := func(t *testing.T, dir string) (*DB, string) {
		t.Helper()
		local := filepath.Join(root, dir, "test.sqlite3")
		db, err := Open(context.Background(), Config{
			LocalPath:  local,
			Migrations: []string{`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`},
		})
		if err != nil {
			t.Fatalf("Open(%q): %v", local, err)
		}
		// Ask SQLite which file it opened rather than trusting that one appeared
		// where it was wanted: the failure guarded against is a DSN that opens
		// something else, and only SQLite can say what it opened.
		var got string
		if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&got); err != nil {
			t.Fatalf("asking which file is open for %q: %v", local, err)
		}
		want, err := os.Stat(local)
		if err != nil {
			t.Fatalf("the DSN for %q opened %q instead: %v", local, got, err)
		}
		opened, err := os.Stat(got)
		if err != nil {
			t.Fatalf("s3lite reports %q open for %q, and it cannot be stat'd: %v", got, local, err)
		}
		if !os.SameFile(want, opened) {
			t.Fatalf("the DSN for %q opened %q", local, got)
		}
		return db, local
	}

	for _, dir := range []string{"plain", "with space", "a+b", "a&b", "a=b", "café"} {
		t.Run(dir, func(t *testing.T) {
			db, _ := openAt(t, dir)
			_ = db.Close()
		})
	}

	t.Run("two databases sharing a prefix stay separate", func(t *testing.T) {
		a, _ := openAt(t, "my-db")
		defer func() { _ = a.Close() }()
		b, _ := openAt(t, "my-other")
		defer func() { _ = b.Close() }()

		if _, err := a.Exec(`INSERT INTO items (name) VALUES ('a')`); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := b.QueryRow(`SELECT count(*) FROM items`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("the second database sees %d of the first's rows: they are one file", n)
		}
	})
}

func TestConnectHonoursContextDuringSwap(t *testing.T) {
	// A swap holds the gate for writing while it rebuilds the local file. A Connect
	// racing it with a deadline must return ctx.Err() promptly — and the gate must
	// not be poisoned afterwards: the abandoned lock acquisition is released in the
	// background, so later swaps and connects proceed normally.
	drv, err := sharedDriver()
	if err != nil {
		t.Fatal(err)
	}
	c := newStableConnector(drv, filepath.Join(t.TempDir(), "db.sqlite3"), false, "", "", false)

	swapEntered := make(chan struct{})
	swapRelease := make(chan struct{})
	swapDone := make(chan error, 1)
	go func() {
		swapDone <- c.swapFiles(false, func() error { // fn runs with the gate held
			close(swapEntered)
			<-swapRelease
			return nil
		})
	}()
	<-swapEntered

	// The gate is held: a bounded Connect must give up at its deadline, not wait for
	// the swap to finish.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	conn, err := c.Connect(ctx)
	elapsed := time.Since(start)
	if err == nil {
		conn.Close()
		t.Fatal("Connect during a held swap must fail with the caller's ctx error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Connect did not honour its deadline; blocked %v behind the swap", elapsed)
	}

	// Release the swap; the connector must be fully usable again.
	close(swapRelease)
	if err := <-swapDone; err != nil {
		t.Fatalf("swap: %v", err)
	}

	// The abandoned Connect's background lock acquisition must not leak a read
	// lock: a follow-up swap (write lock) and a fresh Connect both succeed.
	if err := c.swapFiles(false, nil); err != nil {
		t.Fatalf("swap after an abandoned Connect: %v", err)
	}
	conn, err = c.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect after the swap released: %v", err)
	}
	conn.Close()
}

func TestQueryDeadlineNotStuckBehindSwap(t *testing.T) {
	// The same guarantee through database/sql: a QueryRowContext with a deadline,
	// issued while a swap holds the gate, errors at the deadline instead of queueing.
	// MaxIdleConns(0) forces the query to dial a fresh connection, so it must pass
	// through the gated Connect rather than reuse a pooled pre-swap connection.
	ctx := context.Background()
	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxIdleConns(0)

	swapEntered := make(chan struct{})
	swapRelease := make(chan struct{})
	swapDone := make(chan error, 1)
	go func() {
		swapDone <- db.connector.swapFiles(false, func() error {
			close(swapEntered)
			<-swapRelease
			return nil
		})
	}()
	<-swapEntered

	qctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	var n int
	err = db.QueryRowContext(qctx, `SELECT count(*) FROM items`).Scan(&n)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("a bounded query during a held swap must fail, not wait it out")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("query did not honour its deadline; blocked %v behind the swap", elapsed)
	}

	close(swapRelease)
	if err := <-swapDone; err != nil {
		t.Fatalf("swap: %v", err)
	}
	// Steady state restored: the same handle serves once the swap releases.
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatalf("query after the swap released: %v", err)
	}
}
