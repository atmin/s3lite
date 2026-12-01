// Written by s3lite as a ledger test of its copy of litestream v0.5.18: see internal/litestream/patches/.

package litestream

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/superfly/ltx"
	_ "modernc.org/sqlite"
)

// ledger2Client is a replica client that stores nothing. The test needs a
// replica to open the database, and never reads it back.
type ledger2Client struct{}

func (ledger2Client) Type() string                    { return "ledger2" }
func (ledger2Client) Init(context.Context) error      { return nil }
func (ledger2Client) SetLogger(*slog.Logger)          {}
func (ledger2Client) DeleteAll(context.Context) error { return nil }
func (ledger2Client) DeleteLTXFiles(context.Context, []*ltx.FileInfo) error {
	return nil
}

func (ledger2Client) LTXFiles(context.Context, int, ltx.TXID, bool) (ltx.FileIterator, error) {
	return ltx.NewFileInfoSliceIterator(nil), nil
}

func (ledger2Client) OpenLTXFile(context.Context, int, ltx.TXID, ltx.TXID, int64, int64) (io.ReadCloser, error) {
	return nil, os.ErrNotExist
}

func (ledger2Client) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	n, err := io.Copy(io.Discard, r)
	if err != nil {
		return nil, err
	}
	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: n}, nil
}

// TestLedger2_SnapshotReaderSurvivesDBClose proves ledger row 2: a snapshot
// reader that still streams pages holds its own handles, so the close of the
// database handle does not break it.
//
// The uploader drains the reader, and in practice that is a compaction
// goroutine that outlives the call that created the reader. When the reader
// read pages off db.f, the close of db.f in DB.Close was a data race against
// writeLTXFromDB, and the upload failed with "read database page N: invalid
// argument".
//
// The test closes the handle as DB.Close does, and calls nothing else of
// DB.Close: the rest of DB.Close waits for chkMu, which an undrained snapshot
// reader holds.
func TestLedger2_SnapshotReaderSurvivesDBClose(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db")
	db := NewDB(dbPath)
	db.MonitorInterval = 0
	db.Replica = NewReplicaWithClient(db, ledger2Client{})
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqldb.Close() })

	if _, err := sqldb.Exec(`PRAGMA journal_mode = wal`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}
	// The rows span many pages, so the drain below reads many pages.
	for i := range 200 {
		if _, err := sqldb.Exec(`INSERT INTO t VALUES (?, ?)`, i, make([]byte, 2000)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// The checkpoint moves the pages from the WAL into the database file.
	// writeLTXFromDB takes a page from the WAL when the WAL holds it, so
	// without the checkpoint the snapshot never reads the database file.
	if err := db.checkpoint(ctx, CheckpointModeTruncate, &db.syncState); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	_, r, err := db.SnapshotReader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// This is what DB.Close does to the handle, and nothing else.
	db.mu.Lock()
	f := db.f
	db.f = nil
	db.mu.Unlock()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	n, err := io.Copy(io.Discard, r)
	if err != nil {
		t.Fatalf("drain the snapshot after the close of the database handle: %v", err)
	}
	if n == 0 {
		t.Fatal("the snapshot held no bytes")
	}
}
