// Written by s3lite as a ledger test of its copy of litestream v0.5.18: see internal/litestream/patches/.

package litestream

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"
	_ "modernc.org/sqlite"
)

// ledger4Block marks the context of a call that ledger4Client holds until the
// context ends.
type ledger4Block struct{}

// ledger4Client is a replica client that stores nothing. A listing with
// ledger4Block in its context stalls until the context ends, as a listing
// against a replica that does not answer does.
type ledger4Client struct {
	stalled     chan struct{}
	stalledOnce sync.Once
}

func (c *ledger4Client) Type() string                    { return "ledger4" }
func (c *ledger4Client) Init(context.Context) error      { return nil }
func (c *ledger4Client) SetLogger(*slog.Logger)          {}
func (c *ledger4Client) DeleteAll(context.Context) error { return nil }
func (c *ledger4Client) DeleteLTXFiles(context.Context, []*ltx.FileInfo) error {
	return nil
}

func (c *ledger4Client) LTXFiles(ctx context.Context, _ int, _ ltx.TXID, _ bool) (ltx.FileIterator, error) {
	if ctx.Value(ledger4Block{}) != nil {
		c.stalledOnce.Do(func() { close(c.stalled) })
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return ltx.NewFileInfoSliceIterator(nil), nil
}

func (c *ledger4Client) OpenLTXFile(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
	return nil, os.ErrNotExist
}

func (c *ledger4Client) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	n, err := io.Copy(io.Discard, r)
	if err != nil {
		return nil, err
	}
	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: n}, nil
}

// ledger4WaitInIsOpen waits until a goroutine waits in DB.IsOpen. The caller
// holds db.mu, so a goroutine in IsOpen waits for it.
func ledger4WaitInIsOpen(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		n := runtime.Stack(buf, true)
		if strings.Contains(string(buf[:n]), ").IsOpen(") {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no store monitor reached DB.IsOpen")
}

// TestLedger4_StoreCloseBoundedWhileDBStartStalls proves ledger row 4:
// Store.Close closes its databases before it stops its monitors, so it returns
// within its bound while the start of a database stalls on the replica.
//
// The start of a database holds db.mu while it lists the replica. A store
// monitor then waits for db.mu in DB.IsOpen, where it cannot see the end of the
// store context. Only DB.Close ends the stalled listing, because it cancels the
// context of the database. A Store.Close that waits for its monitors first
// waits for a listing that nothing ends.
func TestLedger4_StoreCloseBoundedWhileDBStartStalls(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "db")
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqldb.Close() })
	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	client := &ledger4Client{stalled: make(chan struct{})}
	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplicaWithClient(db, client)
	db.Replica.MonitorEnabled = false

	s := NewStore([]*DB{db}, CompactionLevels{{Level: 0}, {Level: 1, Interval: time.Hour}})
	s.Logger = slog.New(slog.DiscardHandler)
	s.CompactionMonitorEnabled = false
	s.L0Retention = time.Hour
	s.L0RetentionCheckInterval = time.Millisecond
	const bound = time.Second
	s.SetShutdownSyncTimeout(bound)
	if err := s.Open(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The first sync starts the database. It holds db.mu while it lists the
	// replica, and the listing stalls until the context of the database ends.
	synced := make(chan error, 1)
	go func() { synced <- db.Sync(context.WithValue(db.ctx, ledger4Block{}, true)) }()
	select {
	case <-client.stalled:
	case err := <-synced:
		t.Fatalf("the start of the database did not reach the replica: %v", err)
	}
	ledger4WaitInIsOpen(t)

	closed := make(chan error, 1)
	start := time.Now()
	go func() { closed <- s.Close(context.Background()) }()
	select {
	case <-closed:
	case <-time.After(bound + 5*time.Second):
		// End the stalled listing, so the goroutines of the test can end.
		db.cancel()
		t.Fatalf("Store.Close did not return within %v while the start of a database stalled", bound+5*time.Second)
	}
	if elapsed := time.Since(start); elapsed > bound+5*time.Second {
		t.Fatalf("Store.Close took %v", elapsed)
	}
	<-synced
}
