package s3lite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
)

// The stable connector keeps a single *sql.DB valid for the whole life of an
// s3lite instance, even though a promote rebuilds the local file underneath it.
//
// Without this, a leased DB would have to swap its *sql.DB on every role change,
// and any caller that held the old handle (the obvious thing to do) would find
// it closed. Instead, Open hands back one *sql.DB built on stableConnector:
//
//   - Each physical connection is dialed against the current local file in the
//     current mode (read-write for the writer, read-only for a follower) and is
//     tagged with a generation number.
//   - A role change or file swap bumps the generation. Superseded connections are
//     rejected from the pool (ResetSession/IsValid return ErrBadConn/false), so
//     database/sql discards them and dials fresh ones.
//   - While the local file is being replaced (promote restore), connection
//     creation is gated so no connection ever observes a half-written database.
//
// The caller keeps one *sql.DB forever; the churn is invisible.

// sharedDriver returns the registered modernc SQLite driver. sql.OpenDB needs a
// driver.Connector, and the connector needs the underlying driver.Driver; the
// cleanest way to obtain it without importing driver internals is to open a
// throwaway handle and read its Driver().
var (
	driverOnce sync.Once
	driverRef  driver.Driver
	driverErr  error
)

func sharedDriver() (driver.Driver, error) {
	driverOnce.Do(func() {
		d, err := sql.Open("sqlite", ":memory:")
		if err != nil {
			driverErr = err
			return
		}
		driverRef = d.Driver()
		_ = d.Close()
	})
	return driverRef, driverErr
}

// buildDSN renders the connection string with per-connection pragmas so they
// apply to every pooled connection. A follower pins query_only so it cannot
// mutate the file; a writer sets WAL journal mode plus the configurable
// synchronous level and transaction-begin mode (Config.Synchronous/TxLock,
// pre-normalized by Open — empty means the defaults below).
//
// The default synchronous=NORMAL drops the per-commit WAL fsync (SQLite still
// fsyncs before a checkpoint), which is safe here: WAL mode keeps the file
// consistent across an OS crash even at NORMAL, and the only durability it costs
// is the un-fsynced WAL tail on a hard crash/power loss. That window is already
// dominated by litestream's asynchronous replication window (see the durability
// note in the README), so NORMAL does not weaken s3lite's actual guarantee — it
// just avoids an fsync per commit. Consumers whose own contract makes a commit
// mean fsynced-to-disk opt into FULL. Both knobs apply only to the writer; a
// query_only follower never writes.
//
// A replicated writer additionally disables SQLite's autocheckpoint: litestream
// captures committed pages from WAL frames, and a checkpoint that fully backfills
// the WAL lets the next commit restart it — after which litestream resumes from
// the restarted WAL and silently skips every frame it had not yet captured.
// litestream's long-running read transaction normally pins the backfill so an
// application checkpoint can never complete under it, but that lock exists only
// once its lazy init has run (the first ~1s monitor tick). A writer reopening a
// large crash-recovered WAL (SQLite's autocheckpoint threshold is 1000 pages) and
// committing immediately lands exactly in that window — the crash-reacquire
// rewind (TestCrashRestartResumedTenureSurvivesRestore, INVARIANTS.md #9). With
// replication on, litestream owns checkpointing entirely (it checkpoints only
// after capturing to the WAL end); without it there is no other checkpointer, so
// SQLite's default stays.
// path is interpolated, so it must have passed checkLocalPath first.
func buildDSN(path string, readOnly bool, synchronous, txlock string, replicated bool) string {
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)"
	if readOnly {
		return dsn + "&_pragma=query_only(1)"
	}
	if txlock != "" {
		dsn += "&_txlock=" + txlock
	}
	if synchronous == "" {
		synchronous = "NORMAL"
	}
	dsn += "&_pragma=journal_mode(WAL)&_pragma=synchronous(" + synchronous + ")"
	if replicated {
		dsn += "&_pragma=wal_autocheckpoint(0)"
	}
	return dsn
}

// uriMetaChars are the characters SQLite reads as URI syntax inside a filename:
// '#' opens a fragment, '?' opens the query buildDSN's pragmas live in, and '%'
// begins a percent-escape.
const uriMetaChars = "#?%"

// checkLocalPath refuses a LocalPath the DSN would not read back as itself. Only
// '?' truncates the DSN buildDSN renders today — the missing "file:" prefix turns
// SQLite's URI parsing off, which is what spares '#' and '%'. All three are
// refused anyway, because that immunity is a property of the current spelling
// rather than of the path: one URI-only parameter in the DSN would restore the
// prefix and silently re-open the other two.
//
// The alternative is escaping, and it is refused because a database already
// standing under such a path is at the truncated path and works, self-
// consistently, across reopens: escaping would look where the caller pointed,
// find nothing, and open an empty database beside real data — and with
// replication on it is worse, since litestream is given LocalPath unparsed and
// would be replicating a file SQLite never writes. A refusal moves no bytes and
// names the character to remove. Escaping is also not a local change: '%' is the
// escape mechanism the other two ride, so covering it means owning the whole URI
// grammar on every platform, including the Windows 'C:\' and '\\host\share'
// spellings that work today only because nothing parses them.
func checkLocalPath(path string) error {
	i := strings.IndexAny(path, uriMetaChars)
	if i < 0 {
		return nil
	}
	return fmt.Errorf("s3lite: LocalPath %q is not usable: %q is SQLite URI syntax, so the file opened would not be the file named — a database path may not contain '#', '?' or '%%'",
		path, path[i:i+1])
}

type stableConnector struct {
	drv  driver.Driver
	path string
	// Writer-connection pragmas, fixed for the connector's life (normalized
	// Config.Synchronous/TxLock; empty means buildDSN's defaults).
	synchronous string
	txlock      string
	// replicated disables SQLite's autocheckpoint on writer connections, because
	// litestream owns checkpointing when a replica is configured (see buildDSN).
	replicated bool

	gen atomic.Uint64 // bumped on every mode change / file swap

	// gate serializes connection creation against file swaps: Connect holds it
	// for reading, a swap holds it for writing across the file mutation.
	gate     sync.RWMutex
	readOnly bool // guarded by gate
}

func newStableConnector(drv driver.Driver, path string, readOnly bool, synchronous, txlock string, replicated bool) *stableConnector {
	c := &stableConnector{drv: drv, path: path, synchronous: synchronous, txlock: txlock, replicated: replicated, readOnly: readOnly}
	c.gen.Store(1)
	return c
}

func (c *stableConnector) Driver() driver.Driver { return c.drv }

// swapFiles blocks new connections, runs fn (which rebuilds the local file),
// flips the mode, and bumps the generation so pre-swap connections are dropped.
// fn runs with the gate held for writing; if fn fails the generation is still
// bumped so any connection opened before the aborted swap is discarded.
func (c *stableConnector) swapFiles(readOnly bool, fn func() error) error {
	c.gate.Lock()
	defer func() {
		c.readOnly = readOnly
		c.gen.Add(1)
		c.gate.Unlock()
	}()
	if fn != nil {
		return fn()
	}
	return nil
}

// setMode flips read-only/read-write without touching the file (used on demote,
// which keeps the file but must stop accepting writes immediately). Bumping the
// generation forces existing connections to be re-dialed in the new mode.
func (c *stableConnector) setMode(readOnly bool) {
	c.gate.Lock()
	c.readOnly = readOnly
	c.gen.Add(1)
	c.gate.Unlock()
}

func (c *stableConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if !c.rlock(ctx) {
		return nil, ctx.Err()
	}
	dsn := buildDSN(c.path, c.readOnly, c.synchronous, c.txlock, c.replicated)
	gen := c.gen.Load()
	c.gate.RUnlock()

	conn, err := c.drv.Open(dsn)
	if err != nil {
		return nil, err
	}
	return &genConn{Conn: conn, connector: c, gen: gen}, nil
}

// rlock acquires the gate for reading while honouring ctx, so a query with a
// deadline is not stuck behind a long-running swap. It returns false if ctx is
// cancelled first (the eventual lock is released in the background).
func (c *stableConnector) rlock(ctx context.Context) bool {
	locked := make(chan struct{})
	go func() {
		c.gate.RLock()
		close(locked)
	}()
	select {
	case <-locked:
		return true
	case <-ctx.Done():
		go func() {
			<-locked
			c.gate.RUnlock()
		}()
		return false
	}
}

// genConn wraps a driver connection with the generation it was dialed in. When
// the generation moves on (a swap replaced the file or changed the mode), the
// connection is stale and database/sql is told to discard it. Optional driver
// interfaces are forwarded so the wrapper does not degrade modernc's fast paths.
type genConn struct {
	driver.Conn
	connector *stableConnector
	gen       uint64
}

func (g *genConn) stale() bool { return g.connector.gen.Load() != g.gen }

// ResetSession runs before a pooled connection is reused.
func (g *genConn) ResetSession(ctx context.Context) error {
	if g.stale() {
		return driver.ErrBadConn
	}
	if rs, ok := g.Conn.(driver.SessionResetter); ok {
		return rs.ResetSession(ctx)
	}
	return nil
}

// IsValid runs before a connection is returned to the pool.
func (g *genConn) IsValid() bool {
	if g.stale() {
		return false
	}
	if v, ok := g.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (g *genConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if p, ok := g.Conn.(driver.ConnPrepareContext); ok {
		return p.PrepareContext(ctx, query)
	}
	return g.Conn.Prepare(query)
}

func (g *genConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	var (
		tx  driver.Tx
		err error
	)
	if b, ok := g.Conn.(driver.ConnBeginTx); ok {
		tx, err = b.BeginTx(ctx, opts)
	} else {
		tx, err = g.Conn.Begin() //nolint:staticcheck // fallback for drivers without ConnBeginTx
	}
	if err != nil {
		return nil, err
	}
	// Wrap so a Commit after the connection went stale is refused (see genTx): a tx
	// begun on the leader must not commit locally once we have been demoted.
	return &genTx{Tx: tx, conn: g}, nil
}

// QueryContext is deliberately NOT fenced on staleness. A reader on a connection
// dialed before a swap still holds the old inode and sees a consistent (if stale)
// snapshot; failing such reads would only churn follower refresh with no correctness
// gain, since a stale read can never corrupt the replica. Writes are a different
// matter and are fenced in ExecContext.
func (g *genConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if q, ok := g.Conn.(driver.QueryerContext); ok {
		return q.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (g *genConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	// Fence autocommit writes on a stale connection. Demote bumps the generation to
	// flip the handle read-only, but a connection checked out before the demote (an
	// autocommit Exec on a *sql.Conn, or a stale pooled conn) is still a read-write
	// handle to the local file. Without this check it would commit locally on a lease
	// we no longer hold; that write never replicates and vanishes at the next restore
	// while a follower serves phantom rows. Returning ErrBadConn discards the conn —
	// a pooled caller re-dials read-only, a pinned *sql.Conn caller gets the error.
	if g.stale() {
		return nil, driver.ErrBadConn
	}
	if e, ok := g.Conn.(driver.ExecerContext); ok {
		return e.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (g *genConn) CheckNamedValue(nv *driver.NamedValue) error {
	if c, ok := g.Conn.(driver.NamedValueChecker); ok {
		return c.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

func (g *genConn) Ping(ctx context.Context) error {
	if p, ok := g.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

// genTx wraps a driver transaction so a Commit after the connection's generation
// moved on (a demote fenced the handle) is refused: the tx is rolled back and the
// caller gets driver.ErrBadConn. This closes the hole where a transaction begun on
// the leader and still open at demotion would commit locally on a lease we no longer
// hold — persisting a write that never replicates and is destroyed by the next
// restore. Rollback is left to the embedded Tx (discarding is always safe); a read
// tx whose Commit fails across a refresh swap is a rare, retryable error, which is
// the documented cost of not fencing reads.
type genTx struct {
	driver.Tx
	conn *genConn
}

func (t *genTx) Commit() error {
	if t.conn.stale() {
		_ = t.Tx.Rollback()
		return driver.ErrBadConn
	}
	return t.Tx.Commit()
}
