package s3lite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atmin/s3lite/internal/litestream"
	"github.com/atmin/s3lite/internal/litestream/file"
	"github.com/superfly/ltx"
	"modernc.org/sqlite"
)

// fakeLock is an in-memory model of a single lease lock with the same CAS
// semantics as s3.Leaser (generation fencing, etag preconditions), so the
// leader-lifecycle orchestration can be tested without a conditional-write S3.
type fakeLock struct {
	mu    sync.Mutex
	lease *litestream.Lease
	etagN int
}

func (fl *fakeLock) newLeaseLocked(gen int64, owner string, ttl time.Duration) *litestream.Lease {
	fl.etagN++
	l := &litestream.Lease{
		Generation: gen,
		ExpiresAt:  time.Now().Add(ttl),
		Owner:      owner,
		ETag:       fmt.Sprintf("etag-%d", fl.etagN),
	}
	fl.lease = l
	return cloneLease(l)
}

// acquire takes the lock for owner. It also reports the replaced owner, as tenureClient
// does: the owner of the lock that the acquire replaced, and whether a lock existed.
func (fl *fakeLock) acquire(owner string, ttl time.Duration) (_ *litestream.Lease, replaced string, existed bool, _ error) {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.lease != nil && !fl.lease.IsExpired() {
		return nil, "", false, &litestream.LeaseExistsError{Owner: fl.lease.Owner, ExpiresAt: fl.lease.ExpiresAt}
	}
	gen := int64(1)
	if fl.lease != nil {
		gen = fl.lease.Generation + 1
		replaced, existed = fl.lease.Owner, true
	}
	return fl.newLeaseLocked(gen, owner, ttl), replaced, existed, nil
}

func (fl *fakeLock) renew(prev *litestream.Lease, owner string, ttl time.Duration) (*litestream.Lease, error) {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.lease == nil || fl.lease.ETag != prev.ETag {
		return nil, litestream.ErrLeaseNotHeld
	}
	return fl.newLeaseLocked(fl.lease.Generation, owner, ttl), nil
}

func (fl *fakeLock) release(prev *litestream.Lease) error {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.lease == nil {
		return nil
	}
	if fl.lease.ETag != prev.ETag {
		return litestream.ErrLeaseNotHeld
	}
	fl.lease = nil
	return nil
}

// steal forcibly takes the lock for a new owner, simulating another instance
// acquiring it after expiry (bumps generation + etag, invalidating the holder).
func (fl *fakeLock) steal(owner string, ttl time.Duration) {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	gen := int64(1)
	if fl.lease != nil {
		gen = fl.lease.Generation + 1
	}
	fl.newLeaseLocked(gen, owner, ttl)
}

// hold extends the current lease's expiry without changing its generation, owner, or etag,
// so a crashed holder's lease can be kept deterministically "still held" while a successor
// opens as a follower — decoupling that from the short TTL a test uses to make the loop tick
// fast.
func (fl *fakeLock) hold(d time.Duration) {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.lease != nil {
		fl.lease.ExpiresAt = time.Now().Add(d)
	}
}

// expire forces the current lease to have already lapsed, so the next acquire
// succeeds (bumping the generation) — used to drive a promotion deterministically
// without waiting out a real TTL.
func (fl *fakeLock) expire() {
	fl.mu.Lock()
	defer fl.mu.Unlock()
	if fl.lease != nil {
		fl.lease.ExpiresAt = time.Now().Add(-time.Second)
	}
}

func cloneLease(l *litestream.Lease) *litestream.Lease {
	c := *l
	return &c
}

type fakeLeaser struct {
	lock *fakeLock
	base string // the base of the lock owner, as in tenureLeaser
	// owner is the lock owner of the last acquire, which its renewals write again.
	// replaced and existed are the report of the last successful acquire. Only
	// AcquireLease writes the three, as in tenureLeaser.
	owner        string
	replaced     string
	existed      bool
	ttl          time.Duration
	acquireN     atomic.Int64 // number of AcquireLease attempts that reached the lock
	renewN       atomic.Int64 // number of RenewLease attempts that reached the leaser
	renewBlocks  atomic.Bool  // model a renew into a network black hole (see RenewLease)
	releaseFails atomic.Bool  // model a release lost to the network (see ReleaseLease)
	// onRelease, if set, runs just before ReleaseLease delegates to the lock — a yield's
	// last (delete-the-lock) step. It lets a test observe the moment of release or interpose
	// (e.g. steal the lock so the delete fails ErrLeaseNotHeld). Set once after Open and
	// before YieldLease, so the channel handoff in YieldLease orders the write ahead of this
	// read on the loop goroutine.
	onRelease func()
	// The fields below steer a writer entry; set them before the leaser is used (see
	// installEntryLeaser). acquireDelay delays the response of a successful acquire, and
	// onAcquired runs before that delay. renewHook, called with the number of the
	// renewal, can delay its response or fail it. The lock stamps a lease before the
	// delay, as S3 stamps a lease before a slow response arrives. A response that the
	// context of the caller ends returns the error of the context, and the lock keeps
	// the new lease.
	acquireDelay time.Duration
	onAcquired   func()
	renewHook    func(n int64) (delay time.Duration, err error)
	// renewInFlight counts the renewals that run now, and renewMaxInFlight the most
	// that ever ran at the same time.
	renewInFlight    atomic.Int64
	renewMaxInFlight atomic.Int64
	// renewOK counts the renewals that returned a lease.
	renewOK atomic.Int64
	// blockedLease is a copy of the lease that the first blocked renewal received.
	blockedLease atomic.Pointer[litestream.Lease]
}

// blockAcquireKey marks a context whose AcquireLease blocks until the context is done.
type blockAcquireKey struct{}

// sleepCtx sleeps for d, or until ctx is done. It returns the error of ctx then.
func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeLeaser) Type() string { return "fake" }
func (f *fakeLeaser) AcquireLease(ctx context.Context) (*litestream.Lease, error) {
	if err := ctx.Err(); err != nil { // mirror the real leaser: acquisition does I/O
		return nil, err
	}
	if ctx.Value(blockAcquireKey{}) != nil { // an acquire that never answers
		<-ctx.Done()
		return nil, ctx.Err()
	}
	f.acquireN.Add(1)
	owner, err := newLockOwner(f.base)
	if err != nil {
		return nil, err
	}
	f.owner = owner
	lease, replaced, existed, err := f.lock.acquire(f.owner, f.ttl)
	if err != nil {
		return nil, err
	}
	f.replaced, f.existed = replaced, existed
	if f.onAcquired != nil {
		f.onAcquired()
	}
	if f.acquireDelay > 0 {
		if err := sleepCtx(ctx, f.acquireDelay); err != nil {
			return nil, err
		}
	}
	return lease, nil
}

// replacedOwner reports the lock owner that the last successful acquire replaced.
func (f *fakeLeaser) replacedOwner() (string, bool) { return f.replaced, f.existed }
func (f *fakeLeaser) RenewLease(ctx context.Context, l *litestream.Lease) (*litestream.Lease, error) {
	n := f.renewN.Add(1)
	inFlight := f.renewInFlight.Add(1)
	defer f.renewInFlight.Add(-1)
	for m := f.renewMaxInFlight.Load(); inFlight > m && !f.renewMaxInFlight.CompareAndSwap(m, inFlight); m = f.renewMaxInFlight.Load() {
	}
	var delay time.Duration
	if f.renewHook != nil {
		d, err := f.renewHook(n)
		if err != nil {
			return nil, err
		}
		delay = d
	}
	if f.renewBlocks.Load() {
		// A renew into a network black hole: S3 requests have no overall response
		// timeout, so the call returns nothing until the caller's ctx is done. This
		// is the hazard item 1 fences against — the renew must not outlive its lease.
		f.blockedLease.CompareAndSwap(nil, cloneLease(l))
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lease, err := f.lock.renew(l, f.owner, f.ttl)
	if err == nil && delay > 0 {
		if err := sleepCtx(ctx, delay); err != nil {
			return nil, err
		}
	}
	if err == nil {
		f.renewOK.Add(1)
	}
	return lease, err
}

// armAfterFreshRenewal waits until a renewal of f returns, and then sets armed. The
// keeper then holds a fresh lease, so a late response of the next renewal stays within
// its safe renewal deadline. Call it from the last migration: the handoff follows.
func armAfterFreshRenewal(t *testing.T, f *fakeLeaser, armed *atomic.Bool) {
	n := f.renewOK.Load()
	waitFor(t, 2*time.Second, func() bool { return f.renewOK.Load() > n }, "a fresh renewal of the keeper")
	armed.Store(true)
}
func (f *fakeLeaser) ReleaseLease(ctx context.Context, l *litestream.Lease) error {
	if f.onRelease != nil {
		f.onRelease()
	}
	if f.releaseFails.Load() {
		return errors.New("release boom")
	}
	return f.lock.release(l)
}

// installFakeLeaser points newLeaserFunc at fakes bound to a shared lock for the
// duration of the test. Each Open gets a leaser whose lock owners start with its own
// Config.Owner, or with defaultOwnerBase when Config.Owner is empty, as in newLeaser.
func installFakeLeaser(t *testing.T, lock *fakeLock) {
	t.Helper()
	prev := newLeaserFunc
	newLeaserFunc = func(_ context.Context, _ S3Config, _ string, ttl time.Duration, owner string, _ *slog.Logger) (litestream.Leaser, error) {
		if owner == "" {
			owner = defaultOwnerBase()
		}
		return &fakeLeaser{lock: lock, base: owner, ttl: ttl}, nil
	}
	t.Cleanup(func() { newLeaserFunc = prev })
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", msg)
}

const itemsSchema = `CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT)`

func TestUnleasedFileBackupIsSoleWriter(t *testing.T) {
	// A file:// replica has no conditional-write lease, so the real leaser rejects
	// it and RoleAuto (the default) degrades to the sole writer — no leaser built.
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if !db.IsLeader() {
		t.Fatal("an unleased sole writer should always be leader")
	}
	if db.Generation() != 0 {
		t.Fatalf("an unleased sole writer should have no lease generation, got %d", db.Generation())
	}
	if db.leaser != nil {
		t.Fatal("an unleased instance must not build a leaser")
	}
}

func TestLeasedRoleRequiresS3Backup(t *testing.T) {
	// RoleWriter and RoleFollower demand a lease, so a non-s3 BackupTo (which the
	// real leaser rejects) is a config error rather than a silent uncoordinated writer.
	ctx := context.Background()

	for _, role := range []Role{RoleWriter, RoleFollower} {
		_, err := Open(ctx, Config{
			LocalPath: filepath.Join(t.TempDir(), "db.sqlite3"),
			BackupTo:  "file://" + t.TempDir(),
			Role:      role,
		})
		if err == nil {
			t.Errorf("%s with a file:// BackupTo: Open succeeded, want an error", role)
		}
	}
}

func TestCloseBoundedOnUnreachableReplica(t *testing.T) {
	// A leased writer whose s3 replica is unreachable must still Close within
	// ShutdownSyncTimeout rather than hang on the final flush. A fake lease lets
	// Open reach the writer state without real S3, and a precreated DB makes Open
	// skip restore-from-replica. The replica becomes unreachable after a successful
	// writer entry: during Open the probe reports an empty replica, so the file with
	// no proof resumes as a first writer. After Open only the dead endpoint is left.
	installFakeLeaser(t, &fakeLock{})
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "db.sqlite3")
	if err := precreateWAL(ctx, path); err != nil {
		t.Fatal(err)
	}
	prevProbe := replicaLatestTXIDFunc
	replicaLatestTXIDFunc = func(context.Context, litestream.ReplicaClient) (ltx.TXID, error) { return 0, nil }
	t.Cleanup(func() { replicaLatestTXIDFunc = prevProbe })

	db, err := Open(ctx, Config{
		LocalPath:           path,
		BackupTo:            "s3://s3lite-unreachable-bucket/prefix",
		Role:                RoleWriter,
		ShutdownSyncTimeout: 2 * time.Second,
		S3: S3Config{
			Region:          "us-east-1",
			Endpoint:        "http://127.0.0.1:1", // nothing listening
			AccessKeyID:     "x",
			SecretAccessKey: "y",
		},
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	replicaLatestTXIDFunc = prevProbe // from here the replica is unreachable for every path
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('x')`); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	err = db.Close()
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected Close to error on unreachable replica")
	}
	if elapsed > 10*time.Second {
		t.Fatalf("Close did not honour ShutdownSyncTimeout; took %v", elapsed)
	}
}

func TestWriterAcquiresAndReleasesLease(t *testing.T) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer-1",
		LeaseTTL:   time.Second,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !db.IsLeader() || db.Generation() != 1 {
		t.Fatalf("expected leader at generation 1, got leader=%v gen=%d", db.IsLeader(), db.Generation())
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Close must release the lease so a successor can take over immediately.
	if lock.lease != nil {
		t.Fatalf("Close should have released the lease, still held by %s", lock.lease.Owner)
	}
}

func TestWriterFailsWhenLeaseHeld(t *testing.T) {
	lock := &fakeLock{}
	lock.steal("other-instance", time.Minute)
	installFakeLeaser(t, lock)

	_, err := Open(context.Background(), Config{
		LocalPath: filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleWriter,
		Owner:     "writer-2",
	})
	var held *litestream.LeaseExistsError
	if !errors.As(err, &held) {
		t.Fatalf("expected *litestream.LeaseExistsError, got %v", err)
	}
}

func TestAutoMutualExclusion(t *testing.T) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	open := func(owner string) *DB {
		db, err := Open(ctx, Config{
			LocalPath:  filepath.Join(t.TempDir(), owner+".sqlite3"),
			BackupTo:   replicaDir,
			Role:       RoleAuto,
			Owner:      owner,
			LeaseTTL:   time.Second,
			Migrations: []string{itemsSchema},
		})
		if err != nil {
			t.Fatalf("open %s: %v", owner, err)
		}
		return db
	}

	db1 := open("a")
	defer db1.Close()
	db2 := open("b")
	defer db2.Close()

	leaders := 0
	for _, d := range []*DB{db1, db2} {
		if d.IsLeader() {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("expected exactly one leader, got %d", leaders)
	}
	if !db1.IsLeader() || db2.IsLeader() {
		t.Fatalf("db1 acquired first so should lead; db1=%v db2=%v", db1.IsLeader(), db2.IsLeader())
	}
}

func TestHandoffOnClosePromotesFollower(t *testing.T) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 300 * time.Millisecond

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleAuto,
		Owner:      "leader",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !db1.IsLeader() {
		t.Fatal("db1 should be leader")
	}

	// Follower starts before the row exists, so only promotion's restore can
	// surface it — this exercises restore-to-latest on promote.
	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleAuto,
		Owner:     "follower",
		LeaseTTL:  ttl,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.IsLeader() {
		t.Fatal("db2 should be a follower while db1 holds the lease")
	}

	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('handoff')`); err != nil {
		t.Fatal(err)
	}
	// Durable Close flushes the row and releases the lease.
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, db2.IsLeader, "follower to promote")

	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatalf("promoted follower cannot read replicated row: %v", err)
	}
	if name != "handoff" {
		t.Fatalf("expected handoff, got %s", name)
	}
	// After a clean release the lock is deleted, so the successor's generation
	// resets to 1 (this matches s3.Leaser). It must still hold a real lease.
	if got := db2.Generation(); got < 1 {
		t.Fatalf("promoted follower should hold a lease, got generation %d", got)
	}
}

func TestCachedHandleSurvivesPromotion(t *testing.T) {
	// Reproduces the production hazard: a caller grabs the *sql.DB once (the
	// obvious `database := s3db.DB`, then hands it to repositories) and reuses
	// that exact handle. It must keep working across a promote even though promote
	// rebuilds the local file underneath — the handle identity never changes and
	// the pool transparently re-dials the restored, now-writable database.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 300 * time.Millisecond

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleAuto,
		Owner:      "leader",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleAuto,
		Owner:     "follower",
		LeaseTTL:  ttl,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.IsLeader() {
		t.Fatal("db2 should be a follower while db1 holds the lease")
	}

	// Capture the concrete handle exactly as an application would, before any role
	// change. Everything below uses this pointer, never db2.DB.
	cached := db2.DB
	if err := cached.PingContext(ctx); err != nil {
		t.Fatalf("cached follower handle unusable: %v", err)
	}
	// A follower handle is read-only.
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('nope')`); err == nil {
		t.Fatal("expected write on a read-only follower to fail")
	}

	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('handoff')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil { // durable flush + lease release
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, db2.IsLeader, "follower to promote")

	// The SAME cached handle must now see the replicated row and accept writes.
	var name string
	if err := cached.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatalf("cached handle cannot read replicated row after promote: %v", err)
	}
	if name != "handoff" {
		t.Fatalf("expected handoff, got %q", name)
	}
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after-promote')`); err != nil {
		t.Fatalf("cached handle cannot write after promote: %v", err)
	}
	if cached != db2.DB {
		t.Fatal("handle identity changed across promote; callers that cached it would break")
	}
}

func TestCachedHandleConcurrentReadsAcrossPromotion(t *testing.T) {
	// Hammer the cached handle with concurrent reads while a promote rebuilds the
	// file underneath. Reads may fail transiently during the swap (downtime is
	// acceptable), but the connector must never race, never wedge the handle, and
	// must recover to steady success once promotion completes.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 300 * time.Millisecond

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleAuto,
		Owner:      "leader",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('seed')`); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleAuto,
		Owner:     "follower",
		LeaseTTL:  ttl,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var n int
				_ = cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n)
			}
		}()
	}

	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, db2.IsLeader, "follower to promote under load")
	close(stop)
	wg.Wait()

	// After the storm settles, the same handle must read and write cleanly.
	var n int
	if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatalf("cached handle broken after concurrent promote: %v", err)
	}
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('post')`); err != nil {
		t.Fatalf("cached handle cannot write after concurrent promote: %v", err)
	}
}

func TestCachedHandleFencedOnDemote(t *testing.T) {
	// A writer that loses its lease must stop accepting writes on the exact handle
	// the caller cached, without that handle being closed out from under them.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	ttl := 300 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cached := db.DB
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('while-leader')`); err != nil {
		t.Fatalf("leader handle should accept writes: %v", err)
	}

	demoted := make(chan error, 1)
	db.OnDemote(func(err error) { demoted <- err })
	lock.steal("thief", time.Minute)

	select {
	case <-demoted:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not demote after losing the lease")
	}

	// Same handle, now fenced: writes must be rejected, reads must still work.
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after-demote')`); err == nil {
		t.Fatal("demoted handle must reject writes")
	}
	if err := cached.PingContext(ctx); err != nil {
		t.Fatalf("demoted handle should still serve reads: %v", err)
	}
}

// TestReplicationStatusSurvivesStoreSwap pins the carry across a lease handoff:
// a promote builds a fresh litestream DB whose own LastSuccessfulSyncAt restarts
// at zero, but the replica has not un-synced — so ReplicationStatus must keep
// reporting the last real sync, not read as never-synced. Regression: a
// re-promoted writer that misreported never-synced tripped a downstream health
// monitor into fencing its very first write.
func TestReplicationStatusSurvivesStoreSwap(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('one')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	before := db.ReplicationStatus().LastSyncAt
	if before.IsZero() {
		t.Fatal("precondition: LastSyncAt should be set after a Sync")
	}

	// Swap the litestream store exactly as a demote→promote does: stop drops the
	// synced store, start builds a fresh one whose own sync time is zero. The
	// canceled context stops without a final network sync — that erroring is by
	// design, so the stop return is ignored here as the real demote path does.
	db.mu.Lock()
	_ = db.stopReplicationLocked(canceledContext())
	err = db.startReplicationLocked(ctx)
	db.mu.Unlock()
	if err != nil {
		t.Fatalf("restart replication: %v", err)
	}

	after := db.ReplicationStatus().LastSyncAt
	if after.IsZero() {
		t.Fatal("LastSyncAt reset to zero after a store swap — a re-promoted writer misreads as never-synced")
	}
	// The carry is a floor, not an exact value: if the fresh store lands its own
	// first sync before we read (a fast/warm run), LastSuccessfulSyncAt honestly
	// advances past the carried time and the floor keeps that newer value. The
	// invariant is only that it never regresses below what was carried forward.
	if after.Before(before) {
		t.Errorf("LastSyncAt = %v after swap, regressed below the carried floor %v", after, before)
	}
}

func TestTryPromoteConcurrentSingleFlight(t *testing.T) {
	// N concurrent TryPromote calls on a follower whose lease is free must produce
	// exactly one restore/promote (single-flight under promoteMu) and all return
	// (true, nil). A long TTL keeps the background loop from ticking, so every
	// promotion here comes from TryPromote.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.IsLeader() {
		t.Fatal("db should start as a follower")
	}

	var promotes atomic.Int64
	db.OnPromote(func() { promotes.Add(1) })

	const n = 16
	results := make([]bool, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = db.TryPromote(ctx)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Errorf("goroutine %d: unexpected error %v", i, errs[i])
		}
		if !results[i] {
			t.Errorf("goroutine %d: TryPromote returned false, want true", i)
		}
	}
	if got := promotes.Load(); got != 1 {
		t.Fatalf("expected exactly one promotion under concurrency, got %d", got)
	}
	if !db.IsLeader() {
		t.Fatal("db should be leader after TryPromote")
	}
}

func TestTryPromoteStillHeldReturnsFalse(t *testing.T) {
	// A lease held by a live writer elsewhere makes TryPromote a no-op: (false, nil),
	// and the instance stays a read-only follower.
	lock := &fakeLock{}
	lock.steal("other-instance", time.Minute)
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ok, err := db.TryPromote(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Fatal("TryPromote should return false while the lease is held elsewhere")
	}
	if db.IsLeader() {
		t.Fatal("instance must stay a follower")
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE x (i INTEGER)`); err == nil {
		t.Fatal("follower handle must reject writes (query_only)")
	}
}

func TestTryPromoteAlreadyLeaderDoesNoIO(t *testing.T) {
	// On the writer, TryPromote is a pure fast-path getter: no AcquireLease call.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if !db.IsLeader() {
		t.Fatal("writer should be leader")
	}

	fl := db.leaser.(*fakeLeaser)
	before := fl.acquireN.Load()
	ok, err := db.TryPromote(ctx)
	if err != nil || !ok {
		t.Fatalf("TryPromote on leader: ok=%v err=%v, want true/nil", ok, err)
	}
	if got := fl.acquireN.Load() - before; got != 0 {
		t.Fatalf("TryPromote on the leader must do no AcquireLease, got %d", got)
	}
}

func TestTryPromoteSoleWriter(t *testing.T) {
	// With no s3:// BackupTo there is no leaser; the sole writer is always the
	// writer, so TryPromote returns (true, nil) immediately without touching one.
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.leaser != nil {
		t.Fatal("a non-s3 BackupTo must not build a leaser")
	}

	ok, err := db.TryPromote(ctx)
	if err != nil || !ok {
		t.Fatalf("sole writer TryPromote: ok=%v err=%v, want true/nil", ok, err)
	}
}

func TestTryPromotePromotedHandleIsFreshAndWritable(t *testing.T) {
	// After a TryPromote that actually promotes, the handle sees the previous
	// writer's latest state (restored) and accepts writes.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('before')`); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	// Release the leader so the lease is free, then promote on demand.
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}
	ok, err := db2.TryPromote(ctx)
	if err != nil || !ok {
		t.Fatalf("TryPromote after release: ok=%v err=%v, want true/nil", ok, err)
	}

	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatalf("promoted handle cannot read restored row: %v", err)
	}
	if name != "before" {
		t.Fatalf("expected before, got %q", name)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after')`); err != nil {
		t.Fatalf("promoted handle cannot write: %v", err)
	}
}

func TestTryPromoteRacesBackgroundLoop(t *testing.T) {
	// A short TTL runs the background loop's own promotion attempts concurrently
	// with a storm of TryPromote calls. There must be no double restore (exactly
	// one promotion), the run must be -race clean, and the instance ends leader.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  60 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var promotes atomic.Int64
	db.OnPromote(func() { promotes.Add(1) })

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = db.TryPromote(ctx)
			}
		}()
	}
	wg.Wait()

	waitFor(t, 2*time.Second, db.IsLeader, "instance to promote")
	if got := promotes.Load(); got != 1 {
		t.Fatalf("expected exactly one promotion across loop + TryPromote, got %d", got)
	}
}

func TestTryPromoteContextCancelled(t *testing.T) {
	// A cancelled ctx makes TryPromote return promptly with a non-nil error and
	// leaves the instance a follower.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)

	db, err := Open(context.Background(), Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ok, err := db.TryPromote(ctx)
	if err == nil {
		t.Fatal("cancelled ctx should return an error")
	}
	if ok {
		t.Fatal("cancelled TryPromote must not report leadership")
	}
	if db.IsLeader() {
		t.Fatal("instance must remain a follower")
	}
}

func TestTryPromoteAfterCloseReturnsErrClosed(t *testing.T) {
	// A TryPromote that begins after Close must not resurrect the instance.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	ok, err := db.TryPromote(ctx)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got ok=%v err=%v", ok, err)
	}
	if db.IsLeader() {
		t.Fatal("a closed instance must not become leader")
	}
}

func TestFollowerRefreshSeesNewWrites(t *testing.T) {
	// A follower with FollowerRefreshInterval set picks up writes the leader makes
	// after the follower opened, on the stable handle, without becoming writable.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if err := db1.Sync(ctx); err != nil { // publish the schema to the replica
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.IsLeader() {
		t.Fatal("db2 should be a follower")
	}
	cached := db2.DB

	// A new row on the leader, published to the replica after the follower opened.
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('fresh')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	waitFor(t, 5*time.Second, func() bool {
		var n int
		if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
			return false
		}
		return n == 1
	}, "follower to refresh to the new row")

	if cached != db2.DB {
		t.Fatal("refresh must not replace the stable handle")
	}
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('nope')`); err == nil {
		t.Fatal("a refreshed follower handle must stay read-only")
	}
}

func TestFollowerRefreshNoOpWhenUnchanged(t *testing.T) {
	// An idle replica must produce zero swaps: OnRefresh never fires while the
	// leader is quiet, so followers do not churn connections on every tick.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('seed')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var refreshes atomic.Int64
	db2.OnRefresh(func() { refreshes.Add(1) })

	time.Sleep(400 * time.Millisecond) // several refresh intervals, leader quiet

	if got := refreshes.Load(); got != 0 {
		t.Fatalf("idle follower must not swap; OnRefresh fired %d times", got)
	}
}

func TestFollowerRefreshDisabledByDefault(t *testing.T) {
	// With FollowerRefreshInterval unset (0), a follower serves its Open-time
	// snapshot and never picks up later writes — bit-identical to prior behaviour.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('seed')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
		// FollowerRefreshInterval intentionally unset (0).
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	// The follower restored the seed row at Open.
	var n int
	if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("follower should serve the Open snapshot (1 row), got %d", n)
	}

	// A later write must NOT reach the follower — refresh is off.
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('second')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)

	if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("refresh is disabled; follower must still see only 1 row, got %d", n)
	}
}

func TestFollowerRefreshDoesNotClobberPromotion(t *testing.T) {
	// Refresh ticks and (external) TryPromote calls both serialise on promoteMu, so
	// a promotion racing refresh yields exactly one becomeLeaderLocked and a
	// writable, up-to-date handle. Run under -race.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 80 * time.Millisecond

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('x')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                ttl,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var promotes atomic.Int64
	db2.OnPromote(func() { promotes.Add(1) })

	// Free the lease; db2's loop promotes while refresh ticks and external
	// TryPromote calls contend for promoteMu.
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = db2.TryPromote(ctx)
			}
		}()
	}
	wg.Wait()

	waitFor(t, 3*time.Second, db2.IsLeader, "follower to promote")
	if got := promotes.Load(); got != 1 {
		t.Fatalf("expected exactly one promotion across refresh + promote, got %d", got)
	}
	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatalf("promoted follower cannot read: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO items (name) VALUES ('y')`); err != nil {
		t.Fatalf("promoted follower cannot write: %v", err)
	}
}

func TestFollowerRefreshErrorIsNonFatal(t *testing.T) {
	// A refresh whose replica probe fails must be logged and shrugged off: the
	// follower keeps serving its current state and does not promote. The probe is
	// injected to fail so the test stays fast and deterministic (no real backend).
	lock := &fakeLock{}
	lock.steal("other-instance", time.Minute) // held elsewhere: no promotion
	installFakeLeaser(t, lock)

	prev := replicaLatestTXIDFunc
	replicaLatestTXIDFunc = func(context.Context, litestream.ReplicaClient) (ltx.TXID, error) {
		return 0, errors.New("probe boom")
	}
	t.Cleanup(func() { replicaLatestTXIDFunc = prev })

	ctx := context.Background()
	db, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                "file://" + t.TempDir(),
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	time.Sleep(200 * time.Millisecond) // let several refresh ticks fail

	if db.IsLeader() {
		t.Fatal("a follower must not promote when refresh fails")
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("follower must keep serving despite refresh failures: %v", err)
	}
}

func TestFollowerRefreshConcurrentReadsSurviveSwap(t *testing.T) {
	// Reads on the cached handle across refresh swaps may fail transiently but must
	// never go backwards (torn read) and must converge to the full state. Run under
	// -race.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var last int
			for {
				select {
				case <-stop:
					return
				default:
				}
				var n int
				if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
					continue // a transient error at a swap boundary is acceptable
				}
				if n < last {
					t.Errorf("row count went backwards across a swap: %d < %d", n, last)
					return
				}
				last = n
			}
		}()
	}

	const batches = 10
	for i := 0; i < batches; i++ {
		if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('r')`); err != nil {
			t.Error(err)
			break
		}
		if err := db1.Sync(ctx); err != nil {
			t.Error(err)
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	waitFor(t, 5*time.Second, func() bool {
		var n int
		if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
			return false
		}
		return n == batches
	}, "follower to converge to all rows")

	close(stop)
	wg.Wait()
}

func TestBlockingRenewDemotesBeforeExpiry(t *testing.T) {
	// Fencing hazard: a renew that hangs in a network black hole must not stall the
	// lease loop past the held lease's ExpiresAt. If it did, litestream would keep
	// pushing LTX from its own goroutines while a successor acquires at expiry, so
	// two writers overlap on one replica. Invariant pinned: a holder that cannot
	// confirm its renewal demotes (stops replicating, fences the handle) strictly
	// before ExpiresAt.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	ttl := 600 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cached := db.DB
	fl := db.leaser.(*fakeLeaser)
	demotedAt := make(chan time.Time, 1)
	// Register the callback before the renewals block, so that no demotion can
	// happen without it.
	db.OnDemote(func(error) { demotedAt <- time.Now() })

	// Block every renew from the first tick on (the first tick is TTL/3 ≈ 200ms
	// away, so setting this now beats it). The held lease never advances after that,
	// so the lease that the first blocked renew received has exactly the ExpiresAt
	// that the demotion must beat. The test reads the expiry from that lease, not
	// from the handle: a renewal that began before the block may still advance the
	// lease of the handle.
	fl.renewBlocks.Store(true)

	select {
	case at := <-demotedAt:
		blocked := fl.blockedLease.Load()
		if blocked == nil {
			t.Fatal("the writer demoted, but no renew was blocked")
		}
		if !at.Before(blocked.ExpiresAt) {
			t.Fatalf("demoted at %v, not before lease expiry %v: the fence fired too late, so two writers could overlap", at, blocked.ExpiresAt)
		}
	case <-time.After(ttl + time.Second):
		t.Fatal("writer never demoted while its renew hung: the loop stalled past expiry")
	}

	if db.IsLeader() {
		t.Fatal("demoted writer must not report itself as leader")
	}
	// Same handle, now fenced: writes must be rejected after demote.
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after-demote')`); err == nil {
		t.Fatal("demoted handle must reject writes")
	}
}

func TestShutdownDuringRenewDoesNotDemote(t *testing.T) {
	// The flip side of fencing: a renew interrupted by Close (the PARENT ctx is
	// cancelled) is a shutdown, not a lost lease. It must not demote or fire
	// OnDemote — Close alone owns teardown. This pins tryRenew's parent-ctx branch,
	// the trap in item 1: distinguishing a shutdown from a deadline expiry.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	ttl := 600 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}

	var demoted atomic.Bool
	db.OnDemote(func(error) { demoted.Store(true) })

	fl := db.leaser.(*fakeLeaser)
	fl.renewBlocks.Store(true)
	// The writer entry renews too, so count from after Open.
	before := fl.renewN.Load()

	// Wait until the loop is parked inside the blocking renew, then Close. The
	// parent-ctx cancellation frees the renew well before its deadline (ExpiresAt −
	// TTL/6) could demote, so Close — not the deadline — ends the renew.
	waitFor(t, 3*time.Second, func() bool { return fl.renewN.Load() > before }, "loop to enter renew")

	if err := db.Close(); err != nil {
		t.Fatalf("Close during a hung renew should be clean, got %v", err)
	}
	if demoted.Load() {
		t.Fatal("a renew interrupted by Close must not demote")
	}
}

func TestLeaseLossDemotesWriter(t *testing.T) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	ttl := 300 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	demoted := make(chan error, 1)
	db.OnDemote(func(err error) { demoted <- err })

	// Another instance steals the lock; the writer's next renew must fail and it
	// must stop leading (fencing) before the TTL could let two writers overlap.
	lock.steal("thief", time.Minute)

	select {
	case <-demoted:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not demote after losing the lease")
	}
	if db.IsLeader() {
		t.Fatal("demoted writer must not report itself as leader")
	}
}

func TestSyncRacesRoleTransition(t *testing.T) {
	// DB.Sync reads db.lsDB, which demote (→ nil) and promote (→ a new store) both
	// write under db.mu. A consumer calling Sync during a role transition is a data
	// race on lsDB. The -race detector is the oracle: we assert only that nothing
	// panics and the run stays clean while Sync is hammered across a demote and the
	// re-promote that follows.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 200 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleAuto,
		Owner:      "writer",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('seed')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(ctx); err != nil { // publish so the re-promote has state to restore
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = db.Sync(ctx) // may error mid-transition; only the race detector matters
			}
		}()
	}

	demoted := make(chan error, 1)
	db.OnDemote(func(err error) { demoted <- err })

	// Steal with a short TTL: the writer loses the lease on its next renew (lsDB →
	// nil under mu, racing the Sync reads), and the stolen lease then expires so the
	// demoted instance re-promotes (nil → new store under mu, racing again).
	lock.steal("thief", 100*time.Millisecond)

	select {
	case <-demoted:
	case <-time.After(3 * time.Second):
		close(stop)
		wg.Wait()
		t.Fatal("writer did not demote after the steal")
	}
	waitFor(t, 3*time.Second, db.IsLeader, "demoted instance to re-promote")

	close(stop)
	wg.Wait()
}

func TestSyncNoReplicaIsNoOp(t *testing.T) {
	// Sync on an instance with no replication store — a follower never starts one —
	// is a nil no-op. Covers the currently-untested nil-lsDB branch.
	lock := &fakeLock{}
	lock.steal("other-instance", time.Minute) // held elsewhere: stay a follower
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.IsLeader() {
		t.Fatal("instance should be a follower with no replication store")
	}
	if err := db.Sync(ctx); err != nil {
		t.Fatalf("Sync without a replication store must be a nil no-op, got %v", err)
	}
}

// installRestoreFailSwitch routes restoreDBFunc through a switch: while the
// returned flag is false the real restore runs, once set it fails. Assigned once
// before any refresh/promote goroutine could read it, so flipping the atomic flag
// is the only concurrent mutation.
func installRestoreFailSwitch(t *testing.T) *atomic.Bool {
	t.Helper()
	var fail atomic.Bool
	prev := restoreDBFunc
	restoreDBFunc = func(ctx context.Context, cfg replicaConfig, url, dest string, logger *slog.Logger, onProgress func(applied, total int64)) error {
		if fail.Load() {
			return errors.New("restore boom")
		}
		return prev(ctx, cfg, url, dest, logger, onProgress)
	}
	t.Cleanup(func() { restoreDBFunc = prev })
	return &fail
}

// installAdvanceFailSwitch routes advanceFollowFileFunc (the incremental refresh
// seam) through a switch: while the returned flag is false the real managed follow
// runs, once set it fails without advancing. Mirrors installRestoreFailSwitch;
// assigned once before any refresh goroutine could read it, so flipping the atomic
// flag is the only concurrent mutation.
func installAdvanceFailSwitch(t *testing.T) *atomic.Bool {
	t.Helper()
	var fail atomic.Bool
	prev := advanceFollowFileFunc
	advanceFollowFileFunc = func(ctx context.Context, cfg replicaConfig, url, followPath string, target ltx.TXID) (ltx.TXID, error) {
		if fail.Load() {
			return 0, errors.New("advance boom")
		}
		return prev(ctx, cfg, url, followPath, target)
	}
	t.Cleanup(func() { advanceFollowFileFunc = prev })
	return &fail
}

func TestFollowerRefreshAdvanceFailureKeepsState(t *testing.T) {
	// A refresh whose incremental advance fails must leave the follower serving its
	// current state, never an empty "no such table" database. The advance runs before
	// (and outside) the swap, and the publish copies into a temp before touching the
	// live files, so a failure never destroys the follower. Once the failure clears,
	// the follower converges to the new state.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	failAdvance := installAdvanceFailSwitch(t)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	// Leader publishes one row; it holds the lease (long TTL) so the follower never
	// promotes and only refresh drives its restores.
	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	// The follower restored v1 at Open (Open's restore does not go through the
	// injected seam), so it serves one row now.
	waitFor(t, 3*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 1
	}, "follower to serve its Open snapshot")

	// From here every refresh advance fails; advance the replica so the probe reports
	// something new and the follower keeps trying (and failing) to catch up.
	failAdvance.Store(true)
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v2')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// Across many failing refresh ticks the follower must keep answering with its
	// pre-failure state — the destructive bug shows up here as an error ("no such
	// table") or an empty result.
	deadline := time.Now().Add(400 * time.Millisecond)
	goodReads := 0
	for time.Now().Before(deadline) {
		var n int
		if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
			t.Fatalf("follower stopped serving during a failed refresh (state destroyed): %v", err)
		}
		if n != 1 {
			t.Fatalf("follower lost its state during a failed refresh: got %d rows, want 1", n)
		}
		goodReads++
		time.Sleep(10 * time.Millisecond)
	}
	if goodReads == 0 {
		t.Fatal("no reads happened during the failing window")
	}

	// Clear the failure; the follower must now converge to the advanced state.
	failAdvance.Store(false)
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 2
	}, "follower to converge once the advance recovers")
}

func TestPromoteRestoreFailureLeavesServingFollower(t *testing.T) {
	// A promote whose restore fails must leave a serving read-only follower (of its
	// intact snapshot, not a deleted file) and must release the lease it acquired so
	// another instance can take over. Exercises releaseQuietly on the failure path.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	failRestore := installRestoreFailSwitch(t)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	// A leader seeds one row, then cleanly closes so the lease is free.
	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil { // durable flush + release
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute, // long: no background promote ticks during the test
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	// The follower restored v1 at Open.
	var n int
	if err := db2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("follower should serve v1 at Open: n=%d err=%v", n, err)
	}

	// Promote now fails on the restore step.
	failRestore.Store(true)
	ok, err := db2.TryPromote(ctx)
	if ok || err == nil {
		t.Fatalf("promote should fail when restore fails: ok=%v err=%v", ok, err)
	}

	// Still a follower, still serving v1 read-only.
	if db2.IsLeader() {
		t.Fatal("a failed promote must leave the instance a follower")
	}
	if err := db2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("follower must still serve v1 after a failed promote: n=%d err=%v", n, err)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO items (name) VALUES ('nope')`); err == nil {
		t.Fatal("a failed promote must leave the handle read-only")
	}
	// The acquired lease was released, so a successor could take over.
	lock.mu.Lock()
	held := lock.lease
	lock.mu.Unlock()
	if held != nil {
		t.Fatalf("failed promote must release the lease, still held by %s", held.Owner)
	}
}

func TestPromoteFreshBucketEmptyReplica(t *testing.T) {
	// The empty-replica fallback in the atomic rebuild: a follower promoting against
	// a replica that never received data (a fresh bucket) must end up a writable,
	// empty DB with its migrations applied — not stuck on a missing temp file.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir() // empty: nothing ever synced here

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleFollower,
		Owner:      "follower",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.IsLeader() {
		t.Fatal("should open as a follower")
	}

	ok, err := db.TryPromote(ctx)
	if err != nil || !ok {
		t.Fatalf("fresh-bucket promote should succeed: ok=%v err=%v", ok, err)
	}
	if !db.IsLeader() {
		t.Fatal("should be leader after promoting against an empty replica")
	}
	// Writable, and migrations ran during promote so the schema exists.
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('first')`); err != nil {
		t.Fatalf("promoted fresh DB must accept writes: %v", err)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("promoted fresh DB should hold the one row just written: n=%d err=%v", n, err)
	}
}

func TestPromoteEmptyReplicaCancelledKeepsLocalFile(t *testing.T) {
	// A promotion against an empty replica that is cancelled after the restore found no
	// data must keep the serving local file. The empty database is built at the
	// temporary path, so the live file is replaced only once that database exists.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	writeUnprovenFile(t, localPath, "kept")

	db, err := Open(ctx, Config{
		LocalPath:         localPath,
		BackupTo:          "file://" + t.TempDir(), // empty: nothing ever synced here
		Role:              RoleFollower,
		Owner:             "follower",
		LeaseTTL:          time.Minute,
		OnDemandPromotion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	promoteCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	prev := restoreDBFunc
	restoreDBFunc = func(ctx context.Context, cfg replicaConfig, url, dest string, logger *slog.Logger, onProgress func(applied, total int64)) error {
		err := prev(ctx, cfg, url, dest, logger, onProgress)
		cancel() // the restore found an empty replica; the caller gives up now
		return err
	}
	t.Cleanup(func() { restoreDBFunc = prev })

	if ok, err := db.TryPromote(promoteCtx); ok || err == nil {
		t.Fatalf("TryPromote = (%v, %v), want a failure from the cancelled context", ok, err)
	}
	if db.IsLeader() {
		t.Fatal("a cancelled promotion must leave a follower")
	}
	if got := strings.Join(itemNames(t, db), ","); got != "kept" {
		t.Fatalf("the follower serves %q after the cancelled promotion, want kept", got)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('nope')`); err == nil {
		t.Fatal("a cancelled promotion must leave the handle read-only")
	}
}

func TestGenerationResetsOnCleanHandoff(t *testing.T) {
	// Generation is NOT a durable cross-handoff fencing token, and this test makes
	// that loud and intentional. It increases across takeovers only while the lock
	// object survives (expiry/steal); a clean release deletes the lock, so the next
	// acquirer resets to 1. The sequence a consumer sees is therefore 1 → 2 → 1 — the
	// Generation() doc guarantees exactly this and no more.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	// A writer acquires the empty lock → generation 1.
	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "w1.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "w1",
		LeaseTTL:   200 * time.Millisecond,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := db1.Generation(); got != 1 {
		t.Fatalf("fresh writer should be generation 1, got %d", got)
	}

	// A takeover that keeps the lock object alive (an expiry-steal) bumps the
	// sequence: the new holder is generation 2.
	lock.steal("w2", time.Minute)
	lock.mu.Lock()
	gen2 := cloneLease(lock.lease)
	lock.mu.Unlock()
	if gen2.Generation != 2 {
		t.Fatalf("takeover while the lock survives should be generation 2, got %d", gen2.Generation)
	}

	// The old holder loses the lease and demotes: it now reports no lease (0).
	waitFor(t, 3*time.Second, func() bool { return !db1.IsLeader() }, "old holder to demote")
	if got := db1.Generation(); got != 0 {
		t.Fatalf("demoted holder should report no lease (0), got %d", got)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// The generation-2 holder releases cleanly, which DELETES the lock object.
	if err := lock.release(gen2); err != nil {
		t.Fatalf("clean release of the gen-2 lease: %v", err)
	}
	lock.mu.Lock()
	stillHeld := lock.lease
	lock.mu.Unlock()
	if stillHeld != nil {
		t.Fatal("a clean release must delete the lock object")
	}

	// The next acquirer starts over at generation 1 — the reset that is exactly why
	// this must not be used as an external fencing token across handoffs.
	db3, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "w3.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "w3",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	if got := db3.Generation(); got != 1 {
		t.Fatalf("after a clean handoff the fresh writer resets to generation 1, got %d", got)
	}
}

func TestInFlightTxCannotCommitAfterDemote(t *testing.T) {
	// A transaction begun while leader and still open at demotion must not commit:
	// the demoted writer no longer holds the lease, so a local commit would never
	// replicate and would vanish at the next promote-restore while a follower serves
	// phantom rows. The driver-level fence rolls the tx back and fails Commit.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 300 * time.Millisecond

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if err := db1.Sync(ctx); err != nil { // publish the schema so a successor can restore it
		t.Fatal(err)
	}

	demoted := make(chan error, 1)
	db1.OnDemote(func(err error) { demoted <- err })

	// Begin a tx and insert while still the leader (connection dialed read-write).
	tx, err := db1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO items (name) VALUES ('phantom')`); err != nil {
		t.Fatal(err)
	}

	// Lose the lease; wait for the demote fence to fire.
	lock.steal("thief", time.Minute)
	select {
	case <-demoted:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not demote after losing the lease")
	}

	// The commit must fail — the fence.
	if err := tx.Commit(); err == nil {
		t.Fatal("committing a tx after demote must fail (fencing)")
	}

	// The row must be absent locally: the fenced commit rolled it back.
	var n int
	if err := db1.QueryRowContext(ctx, `SELECT count(*) FROM items WHERE name='phantom'`).Scan(&n); err != nil {
		t.Fatalf("read after fenced commit: %v", err)
	}
	if n != 0 {
		t.Fatalf("phantom row must not persist locally after a fenced commit, got %d", n)
	}

	// And absent from the replica's restored state — it never replicated.
	db2, err := Open(ctx, Config{
		LocalPath:   filepath.Join(t.TempDir(), "successor.sqlite3"),
		RestoreFrom: replicaDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if err := db2.QueryRowContext(ctx, `SELECT count(*) FROM items WHERE name='phantom'`).Scan(&n); err != nil {
		t.Fatalf("read restored successor: %v", err)
	}
	if n != 0 {
		t.Fatalf("phantom row must not appear in the replica, got %d", n)
	}
}

func TestCheckedOutConnWriteFencedOnDemote(t *testing.T) {
	// A *sql.Conn checked out before demotion is pinned to its read-write connection
	// (no pool re-dial). The driver-level fence must reject writes on it after demote,
	// or the demoted writer would persist locally on a lease it no longer holds.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	ttl := 300 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   ttl,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `INSERT INTO items (name) VALUES ('ok')`); err != nil {
		t.Fatalf("checked-out conn should write while leader: %v", err)
	}

	demoted := make(chan error, 1)
	db.OnDemote(func(err error) { demoted <- err })
	lock.steal("thief", time.Minute)
	select {
	case <-demoted:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not demote")
	}

	// The same pinned connection must now reject writes.
	if _, err := conn.ExecContext(ctx, `INSERT INTO items (name) VALUES ('fenced')`); err == nil {
		t.Fatal("checked-out conn must reject writes after demote")
	}
}

func TestReaderTxAcrossRefreshSwapStillReads(t *testing.T) {
	// Reads are deliberately not fenced: a read transaction held across a follower
	// refresh swap keeps serving its consistent (old) snapshot rather than erroring.
	// This pins the design choice that refresh does not kill in-flight readers.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('a')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB
	waitFor(t, 3*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 1
	}, "follower to serve its Open snapshot")

	// Open a read tx and pin its snapshot with a first read (1 row).
	tx, err := cached.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback() // Rollback always succeeds; a Commit here may fail (stale) — the documented cost
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("initial read in tx: n=%d err=%v, want 1", n, err)
	}

	// Advance the replica so the follower performs a refresh swap under the open tx.
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('b')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		var m int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&m) == nil && m == 2
	}, "a fresh read to observe the swapped-in 2 rows")

	// The open tx must still read its consistent snapshot — 1 row, no error, no tear.
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatalf("read tx across the swap must keep serving: %v", err)
	}
	if n != 1 {
		t.Fatalf("read tx must see its pinned snapshot (1 row), got %d", n)
	}
}

func TestDoubleCloseIsIdempotent(t *testing.T) {
	// Close must be safe to call more than once sequentially: the second call is a
	// nil no-op, not a SyncAndWait on an already-closed litestream DB.
	t.Run("leader", func(t *testing.T) {
		lock := &fakeLock{}
		installFakeLeaser(t, lock)
		ctx := context.Background()
		db, err := Open(ctx, Config{
			LocalPath:  filepath.Join(t.TempDir(), "w.sqlite3"),
			BackupTo:   "file://" + t.TempDir(),
			Role:       RoleWriter,
			Owner:      "w",
			LeaseTTL:   time.Minute,
			Migrations: []string{itemsSchema},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("first close: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("second close must be a nil no-op, got %v", err)
		}
	})

	t.Run("follower", func(t *testing.T) {
		lock := &fakeLock{}
		lock.steal("other-instance", time.Minute) // held elsewhere: stays a follower
		installFakeLeaser(t, lock)
		ctx := context.Background()
		db, err := Open(ctx, Config{
			LocalPath: filepath.Join(t.TempDir(), "f.sqlite3"),
			BackupTo:  "file://" + t.TempDir(),
			Role:      RoleFollower,
			Owner:     "f",
			LeaseTTL:  time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		if db.IsLeader() {
			t.Fatal("should be a follower")
		}
		if err := db.Close(); err != nil {
			t.Fatalf("first close: %v", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("second close must be a nil no-op, got %v", err)
		}
	})
}

func TestBrokenMigrationPromotionDoesNotThrash(t *testing.T) {
	// A follower whose migration is invalid acquires the free lease, restores, fails
	// to migrate, and releases — potentially every tick, each doing a full restore.
	// It must never become leader, must keep serving reads, must leave the lease
	// released so a successor is not blocked, and the background loop must back off
	// rather than acquire+restore on every single tick.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	ttl := 150 * time.Millisecond // loop ticks at ttl/3 = 50ms

	db, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleFollower,
		Owner:      "broken",
		LeaseTTL:   ttl,
		Migrations: []string{`THIS IS NOT VALID SQL`},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.IsLeader() {
		t.Fatal("should open as a follower")
	}
	fl := db.leaser.(*fakeLeaser)

	// Across ~36 ticks: never leader, and the read-only handle keeps serving.
	deadline := time.Now().Add(1800 * time.Millisecond)
	for time.Now().Before(deadline) {
		if db.IsLeader() {
			t.Fatal("a follower with a broken migration must never become leader")
		}
		var one int
		if err := db.QueryRowContext(ctx, `SELECT 1`).Scan(&one); err != nil {
			t.Fatalf("follower must keep serving reads while promotion fails: %v", err)
		}
		time.Sleep(30 * time.Millisecond)
	}
	attempts := fl.acquireN.Load()

	// The lease must end released (each failed promote releases it): a successor is
	// never blocked by the thrashing follower.
	waitFor(t, 2*time.Second, func() bool {
		lock.mu.Lock()
		defer lock.mu.Unlock()
		return lock.lease == nil
	}, "lease to be released after a failed promotion")

	// Backoff must throttle attempts well below one per tick (~36 ticks above);
	// without it the follower acquires + restores on every tick.
	if attempts == 0 {
		t.Fatal("expected the follower to attempt promotion at least once")
	}
	if attempts > 18 {
		t.Fatalf("promotion not backed off: %d acquire attempts over ~36 ticks", attempts)
	}
}

func TestConcurrentAutoOpenSingleLeader(t *testing.T) {
	// Two RoleAuto instances opened simultaneously against one lock must resolve to
	// exactly one leader and one serving follower, with no race on the lease CAS.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	type result struct {
		db  *DB
		err error
	}
	results := make([]result, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			db, err := Open(ctx, Config{
				LocalPath:  filepath.Join(t.TempDir(), fmt.Sprintf("db%d.sqlite3", i)),
				BackupTo:   replicaDir,
				Role:       RoleAuto,
				Owner:      fmt.Sprintf("inst-%d", i),
				LeaseTTL:   time.Minute,
				Migrations: []string{itemsSchema},
			})
			results[i] = result{db, err}
		}(i)
	}
	wg.Wait()

	leaders := 0
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("concurrent open %d failed: %v", i, r.err)
		}
		defer r.db.Close()
		if r.db.IsLeader() {
			leaders++
		} else if err := r.db.PingContext(ctx); err != nil { // the follower must still serve
			t.Fatalf("follower %d not serving: %v", i, err)
		}
	}
	if leaders != 1 {
		t.Fatalf("expected exactly one leader from concurrent Opens, got %d", leaders)
	}
}

func TestPromoteAppliesFollowerMigrations(t *testing.T) {
	// A follower can carry migrations the leader never ran; on promotion they must
	// apply, and the pre-existing replicated data must survive the promote-restore.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema}, // base schema only
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('kept')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil { // durable flush + release
		t.Fatal(err)
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
		Migrations: []string{
			itemsSchema,
			`CREATE TABLE IF NOT EXISTS extra (k TEXT)`, // never ran on the leader
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	ok, err := db2.TryPromote(ctx)
	if err != nil || !ok {
		t.Fatalf("promote: ok=%v err=%v", ok, err)
	}
	// The follower's own migration applied at promote-time.
	if _, err := db2.ExecContext(ctx, `INSERT INTO extra (k) VALUES ('v')`); err != nil {
		t.Fatalf("follower migration not applied at promote: %v", err)
	}
	// Pre-existing replicated data survived the promote-restore.
	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items`).Scan(&name); err != nil {
		t.Fatalf("replicated row lost across promote: %v", err)
	}
	if name != "kept" {
		t.Fatalf("expected kept, got %q", name)
	}
}

func TestOpenFailureReleasesLease(t *testing.T) {
	// If becomeLeaderLocked fails during Open (here, a broken migration), Open must
	// release the just-acquired lease so it does not block a successor for a full TTL.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	_, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "writer",
		LeaseTTL:   time.Minute,
		Migrations: []string{`THIS IS NOT VALID SQL`},
	})
	if err == nil {
		t.Fatal("Open with a broken migration must fail")
	}
	lock.mu.Lock()
	held := lock.lease
	lock.mu.Unlock()
	if held != nil {
		t.Fatalf("Open failure must release the acquired lease, still held by %s", held.Owner)
	}
}

// syncBuffer is a mutex-guarded bytes.Buffer for capturing log output written from
// background goroutines (the lease loop) while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestFailedReleaseAfterFailedPromoteIsLoggedAndSwallowed(t *testing.T) {
	// The worst promotion outcome: acquire succeeds, the restore fails, AND the
	// compensating release is lost to the network. releaseQuietly must log the
	// failed release and swallow it — the instance stays a serving follower, and the
	// stuck lease simply times out on the store (nothing here can force-release it).
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	failRestore := installRestoreFailSwitch(t)
	ctx := context.Background()

	logBuf := &syncBuffer{}
	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute, // long: promotion happens only via TryPromote below
		Logger:    slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	failRestore.Store(true)
	db.leaser.(*fakeLeaser).releaseFails.Store(true)

	ok, err := db.TryPromote(ctx)
	if ok || err == nil {
		t.Fatalf("promote should fail on the restore: ok=%v err=%v", ok, err)
	}
	if db.IsLeader() {
		t.Fatal("instance must remain a follower")
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("follower must keep serving after the failed promote+release: %v", err)
	}
	if out := logBuf.String(); !strings.Contains(out, "release lease failed") {
		t.Fatalf("the failed release must be logged, got:\n%s", out)
	}
	// The lease stays held (the release was lost) until its TTL expires — that is
	// the documented cost, not a hang or a panic.
	lock.mu.Lock()
	held := lock.lease
	lock.mu.Unlock()
	if held == nil {
		t.Fatal("a lost release cannot have freed the lease")
	}
}

func TestDemoteOnNonLeaderIsNoOp(t *testing.T) {
	// demote's guard: a demotion request on an instance that is not (or no longer)
	// the leader must do nothing — no OnDemote, no mode change, no panic. The loop
	// can only race one demotion per renew failure, but the guard is what makes a
	// double demote harmless, so pin it directly.
	lock := &fakeLock{}
	lock.steal("other-instance", time.Minute) // held elsewhere: opens as a follower
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	fired := false
	db.OnDemote(func(error) { fired = true })

	db.demote(errors.New("spurious")) // synchronous: returns via the guard

	if fired {
		t.Fatal("demote on a non-leader must not fire OnDemote")
	}
	if db.IsLeader() {
		t.Fatal("still a follower")
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("follower must keep serving after a spurious demote: %v", err)
	}
}

func TestOpenUnknownRoleErrors(t *testing.T) {
	// A leased Open with a Role outside the defined set must fail loudly, naming the
	// value — not silently pick a behaviour.
	installFakeLeaser(t, &fakeLock{})

	_, err := Open(context.Background(), Config{
		LocalPath: filepath.Join(t.TempDir(), "db.sqlite3"),
		BackupTo:  "file://" + t.TempDir(),
		Role:      Role(99),
	})
	if err == nil {
		t.Fatal("Open with an unknown Role must fail")
	}
	if !strings.Contains(err.Error(), "Role(99)") {
		t.Fatalf("error should name the unknown role, got: %v", err)
	}
}

func TestFollowerRefreshStaleTempFailureKeepsServing(t *testing.T) {
	// The rebuild's first step clears a stale temp from a crashed prior rebuild. If
	// even that fails (here: the temp path is occupied by a non-empty directory, so
	// os.Remove fails), the refresh must fail cleanly BEFORE touching the live files
	// — the follower keeps serving — and must recover once the obstruction is gone.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := t.TempDir()

	// The leader holds the lease for the whole test (long TTL), so the follower
	// below never promotes — only refresh ticks drive its rebuilds.
	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   "file://" + replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	db2, err := Open(ctx, Config{
		LocalPath:               localPath,
		BackupTo:                "file://" + replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	// Occupy the temp path with a non-empty directory after the follower opened. The
	// first restore of Open uses the same temp path, and clears it.
	tmp := localPath + ".restoring"
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "obstruction"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Advance the replica so every tick attempts (and fails) a rebuild.
	if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v2')`); err != nil {
		t.Fatal(err)
	}
	if err := db1.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		var n int
		if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
			t.Fatalf("follower stopped serving while the stale-temp clear failed: %v", err)
		}
		if n != 1 {
			t.Fatalf("follower must keep its Open snapshot (1 row) while rebuilds fail, got %d", n)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Remove the obstruction; the next tick rebuilds and converges.
	if err := os.RemoveAll(tmp); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 2
	}, "follower to converge once the stale temp is clearable")
}

// --- Item 3: incremental follower refresh (advanceFollowFileFunc) ---------------

// startIncrementalLeader opens a leader that holds the lease for the whole test (long
// TTL, so any follower opened against the same replica never promotes) and returns
// the replica directory plus an insert-and-sync helper that publishes a row. It
// installs the fake leaser, so followers opened afterward share the same lock.
func startIncrementalLeader(t *testing.T) (replicaDir string, insert func(name string)) {
	t.Helper()
	installFakeLeaser(t, &fakeLock{})
	ctx := context.Background()
	replicaDir = t.TempDir()
	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   "file://" + replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db1.Close() })
	return replicaDir, func(name string) {
		t.Helper()
		if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, name); err != nil {
			t.Fatal(err)
		}
		if err := db1.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestFollowerRefreshIsIncremental(t *testing.T) {
	// The marquee guarantee: a refresh applies only the LTX committed since the
	// follower's position — it does NOT re-download the snapshot. Proof: once the
	// follower has established its private follow file, delete every snapshot from the
	// replica. A full restore would now be impossible (no snapshot); only incremental
	// resume from the retained level-0/1 deltas can bring the follower forward. The
	// follow file's TXID sidecar must also advance in place, not reset.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")

	followerPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	db2, err := Open(ctx, Config{
		LocalPath:               followerPath,
		BackupTo:                "file://" + replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	// One refresh establishes the private follow file and catches up to v2.
	insert("v2")
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 2
	}, "follower to establish its follow file and see v2")

	before, err := litestream.ReadTXIDFile(db2.followPath())
	if err != nil || before == 0 {
		t.Fatalf("follow file sidecar not established: txid=%s err=%v", before, err)
	}

	// Delete every snapshot from the replica. From here only incremental resume works.
	snapDir := file.NewReplicaClient(replicaDir).LTXLevelDir(litestream.SnapshotLevel)
	if err := os.RemoveAll(snapDir); err != nil {
		t.Fatal(err)
	}

	insert("v3")
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 3
	}, "follower to converge to v3 with no snapshot present (incremental resume only)")

	after, err := litestream.ReadTXIDFile(db2.followPath())
	if err != nil {
		t.Fatal(err)
	}
	if after <= before {
		t.Fatalf("follow file sidecar must advance in place: before=%s after=%s", before, after)
	}
}

func TestFollowerRefreshReadsStayConsistent(t *testing.T) {
	// Incremental refresh must never expose a torn or regressed read: a concurrent
	// reader sees a monotonically non-decreasing row count and never an error, and the
	// follower converges to the final state. The swap is the same atomic temp+rename as
	// the full-restore path, now fed by the incremental follow file.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("seed")

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                "file://" + replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	var readErr atomic.Value
	var maxSeen atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			var n int64
			if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
				readErr.Store(err) // a torn swap would surface as "no such table" here
				return
			}
			if prev := maxSeen.Load(); n < prev {
				readErr.Store(fmt.Errorf("row count regressed: saw %d after %d", n, prev))
				return
			} else if n > prev {
				maxSeen.Store(n)
			}
		}
	}()

	const total = 8
	for i := 2; i <= total; i++ {
		insert(fmt.Sprintf("v%d", i))
		time.Sleep(15 * time.Millisecond) // let refresh ticks interleave with reads
	}
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == total
	}, "follower to converge to all writes")

	close(stop)
	wg.Wait()
	if err := readErr.Load(); err != nil {
		t.Fatalf("concurrent read saw an inconsistent state across incremental refresh: %v", err.(error))
	}
	if got := maxSeen.Load(); got != total {
		t.Fatalf("reader never observed the converged state: max seen %d, want %d", got, total)
	}
}

func TestFollowerRefreshReestablishesWhenFollowFileUnusable(t *testing.T) {
	// When the private follow file cannot be resumed — here its TXID sidecar is gone,
	// which drives the same rebuild fallback as the retention-pruned case — the refresh
	// re-establishes it from a full restore and still converges. (The pruned-detection
	// branch of followNeedsReestablish is unit-tested in TestFollowNeedsReestablish.)
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                "file://" + replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	insert("v2")
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 2
	}, "follower to establish its follow file and see v2")

	// Make the follow file unusable for resume: drop its TXID sidecar. The next advance
	// must detect this, discard the follow file, and rebuild via a full restore.
	if err := os.Remove(db2.followPath() + "-txid"); err != nil {
		t.Fatal(err)
	}

	insert("v3")
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == 3
	}, "follower to re-establish and converge to v3")

	if txid, err := litestream.ReadTXIDFile(db2.followPath()); err != nil || txid == 0 {
		t.Fatalf("follow file sidecar must be re-established: txid=%s err=%v", txid, err)
	}
}

func TestFollowNeedsReestablish(t *testing.T) {
	// Unit-test the resume-vs-rebuild decision without a full database: a missing follow
	// file resumes (Restore does the initial full restore itself), a follow file with no
	// usable TXID sidecar rebuilds, a newest snapshot that begins after the saved
	// position (retention pruned the history) rebuilds, and a snapshot covering the
	// saved position resumes. Snapshot content is never read by the decision — only the
	// filename's TXID range — so garbage-content marker files are sufficient.
	ctx := context.Background()
	replicaDir := t.TempDir()
	client := file.NewReplicaClient(replicaDir)
	if err := client.Init(ctx); err != nil {
		t.Fatal(err)
	}
	replica := litestream.NewReplicaWithClient(nil, client)
	followPath := filepath.Join(t.TempDir(), "follower.sqlite3.follow")

	writeSnapshot := func(minTXID, maxTXID ltx.TXID) {
		t.Helper()
		dir := client.LTXLevelDir(litestream.SnapshotLevel)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ltx.FormatFilename(minTXID, maxTXID)), []byte("marker"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want bool, msg string) {
		t.Helper()
		got, err := followNeedsReestablish(ctx, replica, followPath)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", msg, err)
		}
		if got != want {
			t.Fatalf("%s: followNeedsReestablish = %v, want %v", msg, got, want)
		}
	}

	// Missing follow file → not a rebuild (Restore(Follow) does the initial restore).
	check(false, "missing follow file")

	// Follow file present but no usable sidecar → rebuild.
	if err := os.WriteFile(followPath, []byte("db"), 0o644); err != nil {
		t.Fatal(err)
	}
	check(true, "follow file without sidecar")

	// Valid sidecar at TXID 3, newest snapshot covers from TXID 1 → resume.
	if err := litestream.WriteTXIDFile(followPath, 3); err != nil {
		t.Fatal(err)
	}
	writeSnapshot(1, 3)
	check(false, "snapshot covers saved position")

	// Newest snapshot begins at TXID 5, ahead of the saved TXID 3 → pruned → rebuild.
	writeSnapshot(5, 5)
	check(true, "retention pruned past saved position")
}

func TestFollowerRefreshNoGoroutineLeak(t *testing.T) {
	// Each refresh tick starts a follow goroutine and must join it (cancelling the
	// follow makes litestream's Restore return); goroutines must not accumulate across
	// many ticks. Drive refreshes synchronously so the count is deterministic.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
		// No auto-refresh ticker: we drive refreshFollowerOnce ourselves so each tick's
		// follow goroutine is created and joined before we count.
		FollowerRefreshInterval: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	const rounds = 12
	for i := 2; i <= rounds; i++ {
		insert(fmt.Sprintf("v%d", i))
		if _, err := db2.refreshFollowerOnce(ctx); err != nil {
			t.Fatalf("refresh %d failed: %v", i, err)
		}
	}
	var n int
	if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil || n != rounds {
		t.Fatalf("follower did not converge across manual refreshes: got %d err %v", n, err)
	}

	// After all follow goroutines have been joined, the count must settle back near the
	// post-warmup baseline — never grow proportionally to the number of ticks.
	runtime.GC()
	baseline := runtime.NumGoroutine()
	for i := 0; i < 3; i++ { // a few more ticks after the baseline
		insert(fmt.Sprintf("x%d", i))
		if _, err := db2.refreshFollowerOnce(ctx); err != nil {
			t.Fatalf("post-baseline refresh failed: %v", err)
		}
	}
	waitFor(t, 3*time.Second, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+2
	}, fmt.Sprintf("goroutines to settle to ~baseline (%d)", baseline))
}

func TestFollowerRefreshEqualsFullRestore(t *testing.T) {
	// The incrementally-refreshed follower's state must equal a fresh full restore of
	// the same replica: identical rows, and integrity_check ok. This guards the
	// follow-apply's in-place page writes (and page-1 header rewrite) against drift
	// from litestream's own full-restore output.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                "file://" + replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                time.Minute,
		FollowerRefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	const total = 6
	for i := 1; i <= total; i++ {
		insert(fmt.Sprintf("v%d", i))
	}
	waitFor(t, 5*time.Second, func() bool {
		var n int
		return cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n) == nil && n == total
	}, "follower to converge incrementally to all writes")

	// integrity_check on the incrementally-built follower.
	var integ string
	if err := cached.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integ); err != nil {
		t.Fatalf("integrity_check query failed: %v", err)
	}
	if integ != "ok" {
		t.Fatalf("follower integrity_check = %q, want \"ok\"", integ)
	}

	// A fresh full restore of the same replica into a scratch path.
	freshPath := filepath.Join(t.TempDir(), "fresh.sqlite3")
	if err := restoreDB(ctx, replicaConfig{}, "file://"+replicaDir, freshPath, discardLogger(), nil); err != nil {
		t.Fatalf("fresh full restore failed: %v", err)
	}
	fresh, err := sql.Open("sqlite", freshPath)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()

	names := func(db *sql.DB) []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, `SELECT name FROM items ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	got, want := names(cached), names(fresh)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("incremental follower rows %v != fresh full restore rows %v", got, want)
	}
	if len(want) != total {
		t.Fatalf("fresh restore has %d rows, want %d", len(want), total)
	}
}

func TestRefreshPullsOnDemand(t *testing.T) {
	// The exported synchronous pull: a follower with no background cadence at all
	// (FollowerRefreshInterval unset) brings itself current when the consumer asks,
	// reports that it advanced, and stays a read-only follower.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	var refreshes atomic.Int64
	db2.OnRefresh(func() { refreshes.Add(1) })

	// Unchanged replica: no work, no callback, and the caller is told nothing moved.
	if advanced, err := db2.Refresh(ctx); err != nil || advanced {
		t.Fatalf("Refresh on an unchanged replica: got (%v, %v), want (false, nil)", advanced, err)
	}

	insert("v2")
	advanced, err := db2.Refresh(ctx)
	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if !advanced {
		t.Fatal("Refresh must report true when it published newer state")
	}
	var n int
	if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("after Refresh the follower sees %d rows, want 2", n)
	}
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("OnRefresh fired %d times, want exactly 1 (the advance)", got)
	}

	// Refresh never takes the pen, and the handle it publishes is still read-only.
	if db2.IsLeader() {
		t.Fatal("Refresh must not promote")
	}
	if _, err := cached.ExecContext(ctx, `INSERT INTO items (name) VALUES ('nope')`); err == nil {
		t.Fatal("a refreshed follower handle must stay read-only")
	}
	if again, err := db2.Refresh(ctx); err != nil || again {
		t.Fatalf("second Refresh at the same position: got (%v, %v), want (false, nil)", again, err)
	}
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("a no-op Refresh must not fire OnRefresh; total %d", got)
	}
}

func TestRefreshOnWriterIsNoOp(t *testing.T) {
	// A writer already owns the latest state, so Refresh must not touch its files —
	// for a leased leader and for an unleased sole writer alike.
	ctx := context.Background()
	installFakeLeaser(t, &fakeLock{})
	leader, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   "file://" + t.TempDir(),
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()

	sole, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "sole.sqlite3"),
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sole.Close()

	for name, db := range map[string]*DB{"leased leader": leader, "unleased sole writer": sole} {
		advanced, err := db.Refresh(ctx)
		if err != nil || advanced {
			t.Fatalf("%s: Refresh got (%v, %v), want (false, nil)", name, advanced, err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('still writable')`); err != nil {
			t.Fatalf("%s: writes must survive Refresh: %v", name, err)
		}
	}
}

func TestRefreshRacesPromotionAndLoop(t *testing.T) {
	// Refresh is safe from any goroutine: concurrent Refresh, TryPromote and the
	// background loop's own refresh tick serialise on promoteMu, so no rebuild is torn
	// and a promotion winning mid-Refresh degrades Refresh to the writer no-op. Run
	// under -race.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath:  filepath.Join(t.TempDir(), "leader.sqlite3"),
		BackupTo:   replicaDir,
		Role:       RoleWriter,
		Owner:      "leader",
		LeaseTTL:   time.Minute,
		Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	insert := func(name string) {
		t.Helper()
		if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, name); err != nil {
			t.Fatal(err)
		}
		if err := db1.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	insert("v1")

	db2, err := Open(ctx, Config{
		LocalPath:               filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:                replicaDir,
		Role:                    RoleFollower,
		Owner:                   "follower",
		LeaseTTL:                200 * time.Millisecond,
		FollowerRefreshInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	cached := db2.DB

	var wg sync.WaitGroup
	stop := make(chan struct{})
	spin := func(fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := fn(); err != nil && !errors.Is(err, ErrClosed) {
					t.Error(err)
					return
				}
			}
		}()
	}
	for i := 0; i < 4; i++ {
		spin(func() error {
			advanced, err := db2.Refresh(ctx)
			if err != nil {
				return fmt.Errorf("Refresh: %w", err)
			}
			if advanced && db2.IsLeader() {
				// Only the no-op arm may run once we hold the pen — a writer must never
				// have replica state published over its own.
				return errors.New("Refresh advanced a writer's files")
			}
			return nil
		})
	}
	spin(func() error { // a reader, to catch a torn swap
		var n int
		_ = cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n)
		return nil
	})
	spin(func() error {
		_, err := db2.TryPromote(ctx)
		return err
	})

	// Phase 1: the leader holds the pen, so every TryPromote no-ops and the refreshes
	// race the loop's own ticks for the writes landing on the replica.
	for i := 2; i <= 6; i++ {
		insert(fmt.Sprintf("v%d", i))
	}
	time.Sleep(200 * time.Millisecond)

	// Phase 2: free the lock mid-flight so a TryPromote genuinely wins while Refresh
	// calls are in progress, and let the winner settle.
	lock.expire()
	waitFor(t, 5*time.Second, db2.IsLeader, "a racing TryPromote to win the lease")
	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()

	// Whatever the race settled on, the database is intact and holds every write.
	var integ string
	if err := cached.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integ); err != nil {
		t.Fatalf("integrity_check failed after the race: %v", err)
	}
	if integ != "ok" {
		t.Fatalf("integrity_check = %q, want \"ok\"", integ)
	}
	var n int
	if err := cached.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 6 {
		t.Fatalf("promoted instance sees %d rows, want 6", n)
	}
}

func TestRefreshAfterCloseIsClosed(t *testing.T) {
	// Refresh rebuilds local files, so it must refuse once teardown has begun —
	// the same contract TryPromote states.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"),
		BackupTo:  "file://" + replicaDir,
		Role:      RoleFollower,
		Owner:     "follower",
		LeaseTTL:  time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Refresh(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Refresh after Close: got %v, want ErrClosed", err)
	}
}

// --- Item 2: local-ahead promote (self-succession by the tenure proof) ----------

// simulateCrash stops an instance the way a hard kill would: goroutines are torn down
// and files left on disk, but WITHOUT the clean shutdown's final replica sync or lease
// release. The held lease lingers (the test expires it later), so a fresh instance
// opening the same LocalPath reproduces the crash-restart scenario.
func simulateCrash(t *testing.T, db *DB) {
	t.Helper()
	if db.loopCancel != nil {
		db.loopCancel()
	}
	db.wg.Wait()
	db.mu.Lock()
	_ = db.stopReplicationLocked(canceledContext()) // stop the store, no final sync
	db.closed = true                                // neuter the test's deferred Close
	db.mu.Unlock()
	if db.DB != nil {
		_ = db.DB.Close() // release file locks
	}
	db.mu.Lock()
	_ = db.closeWriterLocked() // the last close of the file checkpoints the WAL into the main file
	db.mu.Unlock()
}

// installRestoreCounter routes restoreDBFunc through a call counter (still running the
// real restore), so a test can assert whether a promotion restored or promoted in
// place.
func installRestoreCounter(t *testing.T) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	prev := restoreDBFunc
	restoreDBFunc = func(ctx context.Context, cfg replicaConfig, url, dest string, logger *slog.Logger, onProgress func(applied, total int64)) error {
		n.Add(1)
		return prev(ctx, cfg, url, dest, logger, onProgress)
	}
	t.Cleanup(func() { restoreDBFunc = prev })
	return &n
}

// metaMaxLTXTXID reports the highest L0 TXID recorded in litestream's meta directory
// beside localPath — the position litestream resumes replication from (db.Pos()). It
// reads the on-disk meta dir directly (a throwaway litestream.DB shares no state with a
// live writer), so a test can assert whether a restore left the local position stale.
func metaMaxLTXTXID(t *testing.T, localPath string) ltx.TXID {
	t.Helper()
	_, max, err := litestream.NewDB(localPath).MaxLTX()
	if err != nil {
		t.Fatalf("read meta L0 position: %v", err)
	}
	return max
}

// captureLocalLTXTail commits a forked tail on a leased writer and captures it into the
// LOCAL litestream L0 WITHOUT uploading, leaving the local position several txids ahead
// of the replica. litestream's DB.Sync captures WAL frames into local L0; the replica
// upload is a separate step (SyncAndWait's second half), so driving DB.Sync alone models
// a writer whose monitor captured frames it had not yet shipped when it crashed. The rows
// are named "fork-N" so a later restore can prove none of them leaked into the replica.
func captureLocalLTXTail(t *testing.T, ctx context.Context, db *DB, ns ...int) {
	t.Helper()
	for _, i := range ns {
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("fork-%d", i)); err != nil {
			t.Fatal(err)
		}
		if err := db.lsDB.Sync(ctx); err != nil { // local capture only; no replica upload
			t.Fatalf("local L0 capture: %v", err)
		}
	}
}

// assertReplicaLineage does a fresh full restore of the replica and asserts it holds
// exactly the surviving lineage after a takeover-restore + post-takeover writes: the
// pre-crash prefix (v1..v3), the successor's row, and the post-takeover rows — and none
// of the crashed leader's forked tail. It is the end-to-end onward-replication check the
// stale-state tests share (Open-direct and promote).
func assertReplicaLineage(t *testing.T, ctx context.Context, replicaURL string) {
	t.Helper()
	verifyPath := filepath.Join(t.TempDir(), "verify.sqlite3")
	if err := restoreDB(ctx, replicaConfig{}, replicaURL, verifyPath, discardLogger(), nil); err != nil { // raw restore, uncounted
		t.Fatalf("verify restore: %v", err)
	}
	vdb, err := sql.Open("sqlite", verifyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer vdb.Close()

	var forked int
	if err := vdb.QueryRowContext(ctx, `SELECT count(*) FROM items WHERE name LIKE 'fork-%'`).Scan(&forked); err != nil {
		t.Fatal(err)
	}
	if forked != 0 {
		t.Fatalf("the discarded lineage's forked tail reached the replica: %d fork-* rows present", forked)
	}

	want := []string{"v1", "v2", "v3", "successor-4", "post-6", "post-7"}
	rows, err := vdb.QueryContext(ctx, `SELECT name FROM items ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got = append(got, n)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("replica lineage after takeover-restore = %v, want %v", got, want)
	}
}

func TestPromoteNeedsRestoreDecision(t *testing.T) {
	// The tenure proof in isolation: promote in place only when the acquire replaced a
	// lock, and its owner equals the lock owner in the tenure sidecar. No clean marker
	// exists, so no case probes the replica.
	reporter := &fakeLeaser{}
	db := &DB{
		cfg:    Config{LocalPath: filepath.Join(t.TempDir(), "db.sqlite3")},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		leaser: reporter,
	}
	tenurePath := db.leaseGenPath()

	cases := []struct {
		name        string
		sidecar     string // "" = no sidecar
		replaced    string
		existed     bool
		wantRestore bool
	}{
		{"no sidecar (fresh follower) → restore", "", "node#a", true, true},
		{"same lock owner (self-succession) → promote in place", "tenure node#a\n", "node#a", true, false},
		{"another lock owner (takeover) → restore", "tenure node#a\n", "peer#b", true, true},
		{"a later acquire of the same base → restore", "tenure node#a\n", "node#c", true, true},
		{"the acquire created the lock → restore", "tenure node#a\n", "", false, true},
		{"legacy sidecar equal to the replaced owner → restore", "1\n", "1", true, true},
		{"garbage sidecar → restore", "not-a-number", "not-a-number", true, true},
		{"empty lock owner → restore", "tenure \n", "", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_ = os.Remove(tenurePath)
			if tc.sidecar != "" {
				if err := os.WriteFile(tenurePath, []byte(tc.sidecar), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			reporter.replaced, reporter.existed = tc.replaced, tc.existed
			if got := db.promoteNeedsRestore(context.Background(), &litestream.Lease{Generation: 2, Owner: "node#new"}); got != tc.wantRestore {
				t.Fatalf("promoteNeedsRestore = %v, want %v", got, tc.wantRestore)
			}
		})
	}

	// A leaser that does not report the replaced owner never proves a tenure.
	if err := writeTenure(tenurePath, "node#a"); err != nil {
		t.Fatal(err)
	}
	reporter.replaced, reporter.existed = "node#a", true
	db.leaser = plainLeaser{reporter}
	if !db.promoteNeedsRestore(context.Background(), &litestream.Lease{Generation: 2, Owner: "node#new"}) {
		t.Fatal("a leaser without the report must force a restore")
	}
}

func TestPromoteSelfSuccessionKeepsLocalTail(t *testing.T) {
	// A leased writer that crashes and restarts on the same machine must not restore
	// the replica over its local file: transactions it committed after its last sync
	// are still local and would be lost. Self-succession (no other instance acquired
	// the lease since) promotes in place instead. Pins the core no-silent-rewind bug.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	restoreN := installRestoreCounter(t)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	// Tenure at generation 1: ship [v1..v3], then commit [v4,v5] as an unshipped tail.
	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 5; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w1) // lease stays held at generation 1

	// Restart on the same machine: RoleAuto sees the still-held lease → read-only follower.
	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if w2.IsLeader() {
		t.Fatal("w2 must open as a follower while the stale lease is held")
	}

	lock.expire()
	promoted, err := w2.tryPromoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if !promoted || !w2.IsLeader() {
		t.Fatal("w2 should have promoted itself")
	}

	// Self-succession promotes in place: no restore, and the unshipped tail survives.
	if n := restoreN.Load(); n != 0 {
		t.Fatalf("self-succession must not restore; restoreDBFunc was called %d times", n)
	}
	// The outcome API agrees, so a consumer can skip its rewind-reconciliation pass on a
	// plain restart rather than freezing on every generation > 1. See LastPromoteOutcome.
	if out, ok := w2.LastPromoteOutcome(); !ok || out.Restored {
		t.Fatalf("self-succession promote must report resumed-in-place; got %+v ok=%v", out, ok)
	}
	var count int
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 5 {
		t.Fatalf("self-succession lost the local tail: got %d rows, want 5", count)
	}

	// The recovered tail subsequently replicates: a forced sync ships it, and a fresh
	// full restore of the replica now sees all five rows.
	if err := w2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	verifyPath := filepath.Join(t.TempDir(), "verify.sqlite3")
	if err := restoreDB(ctx, replicaConfig{}, replicaDir, verifyPath, discardLogger(), nil); err != nil { // raw restore, uncounted
		t.Fatalf("verify restore: %v", err)
	}
	vdb, err := sql.Open("sqlite", verifyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer vdb.Close()
	var replicated int
	if err := vdb.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&replicated); err != nil {
		t.Fatal(err)
	}
	if replicated != 5 {
		t.Fatalf("recovered tail did not replicate: replica restore has %d rows, want 5", replicated)
	}
}

func TestPromoteTakeoverRestores(t *testing.T) {
	// If another instance acquired the lease after our crash (a takeover), the replica
	// lineage may have moved on and our local file could be a fork. Promotion must
	// restore rather than ship the fork — detected by the tenure proof, which fails.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	restoreN := installRestoreCounter(t)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	simulateCrash(t, w1) // lease held at generation 1

	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()

	// A successor acquires (bumps the generation to 2), then its lease also lapses.
	lock.steal("other", time.Minute)
	lock.expire()

	promoted, err := w2.tryPromoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if !promoted || !w2.IsLeader() {
		t.Fatal("w2 should have promoted itself")
	}
	// The acquire replaced the lock of "other", not the lock of our tenure, so the guard
	// restores rather than resuming a possibly-forked local file.
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("takeover must restore exactly once; restoreDBFunc was called %d times", n)
	}
	// And the outcome API reports the restore, so a consumer treats the metadata as
	// possibly rewound and reconciles derived state before trusting it.
	if out, ok := w2.LastPromoteOutcome(); !ok || !out.Restored {
		t.Fatalf("takeover promote must report restored; got %+v ok=%v", out, ok)
	}
}

func TestPromoteTakeoverClearsStaleLitestreamState(t *testing.T) {
	// The promote-path sibling of TestOpenDirectTakeoverClearsStaleLitestreamState: a
	// takeover restore driven through the background loop's promote
	// (rebuildLocalFromReplica) must clear the crashed lineage's litestream position too,
	// so the returning writer cannot ship its discarded, forked tail over the successor's
	// lineage. Same stale-state hazard, different entry point. INVARIANTS.md #9.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	successorPath := filepath.Join(t.TempDir(), "successor.sqlite3")

	// Our tenure (generation 1): ship [v1..v3], then a forked tail captured into LOCAL L0
	// only, leaving the local position several txids ahead of the replica.
	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	captureLocalLTXTail(t, ctx, w1, 4, 5, 6)
	staleLocal := metaMaxLTXTXID(t, localPath)
	simulateCrash(t, w1) // lease lingers at generation 1

	// w2 restarts on the same path while the stale lease is still held → opens as a
	// read-only follower.
	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if w2.IsLeader() {
		t.Fatal("w2 must open as a follower while the stale lease is held")
	}

	// The stale lease lapses; a successor on another path takes over (generation 2),
	// extends the replica by a single row, and finishes cleanly (releasing the lease).
	lock.expire()
	succ, err := Open(ctx, Config{
		LocalPath: successorPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "other", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := succ.ExecContext(ctx, `INSERT INTO items (name) VALUES ('successor-4')`); err != nil {
		t.Fatal(err)
	}
	if err := succ.Close(); err != nil {
		t.Fatal(err)
	}
	replicaPos, err := probeReplicaTXID(ctx, replicaDir)
	if err != nil {
		t.Fatal(err)
	}
	if staleLocal <= replicaPos {
		t.Fatalf("test setup: local L0 (%d) must be ahead of the replica (%d) to exercise the stale-state hazard",
			staleLocal, replicaPos)
	}

	// w2 promotes into the free lease; the failed tenure proof forces a restore.
	restoreN := installRestoreCounter(t)
	promoted, err := w2.tryPromoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if !promoted || !w2.IsLeader() {
		t.Fatal("w2 should have promoted itself")
	}
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("takeover must restore exactly once; restoreDBFunc was called %d times", n)
	}

	// The fix under test: the promote restore cleared the stale meta directory, so the
	// local position no longer sits ahead of the replica lineage.
	if got := metaMaxLTXTXID(t, localPath); got > replicaPos {
		t.Fatalf("promote restore left litestream position stale: local L0 max txid %d is ahead of replica %d",
			got, replicaPos)
	}

	// Onward replication is correct: post-takeover writes ship, forked tail never does.
	for i := 6; i <= 7; i++ {
		if _, err := w2.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("post-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w2.Sync(ctx); err != nil {
		t.Fatalf("w2 sync: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("w2 close: %v", err)
	}
	assertReplicaLineage(t, ctx, replicaDir)
}

func TestPromoteMissingGenerationRestores(t *testing.T) {
	// Without a tenure sidecar (it is gone), self-succession cannot be
	// proven, so promotion falls back to the conservative restore.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	restoreN := installRestoreCounter(t)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	simulateCrash(t, w1)
	if err := os.Remove(localPath + ".leasegen"); err != nil { // lose the proof
		t.Fatal(err)
	}

	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()

	lock.expire()
	promoted, err := w2.tryPromoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if !promoted || !w2.IsLeader() {
		t.Fatal("w2 should have promoted itself")
	}
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("missing generation must restore exactly once; restoreDBFunc was called %d times", n)
	}
}

// --- Item 1/2: open-direct fork guard (returning writer acquires at Open) ----------
//
// These pin the sibling of the promote guard: a leased writer whose lease had already
// expired by reopen re-enters via Open's direct AcquireLease (not the loop's promote),
// and must apply the same no-fork-resume rule. See INVARIANTS.md #9.

func TestOpenDirectCleanRestartResumes(t *testing.T) {
	// The dominant, hot path: a writer that cleanly closed and restarts on the same
	// machine must resume its local file in place — NOT re-download the whole database.
	// A clean Close leaves a marker at the synced replica position; the reopen sees the
	// replica unchanged and resumes. Pins the no-regression requirement.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Close(); err != nil { // clean close: syncs, releases the lease, writes the marker
		t.Fatal(err)
	}

	// Count only restores from here on: the reopen must not restore.
	restoreN := installRestoreCounter(t)

	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if !w2.IsLeader() {
		t.Fatal("w2 should acquire the free lease directly at Open and become leader")
	}
	if n := restoreN.Load(); n != 0 {
		t.Fatalf("clean restart must resume in place; restoreDBFunc was called %d times", n)
	}
	if out, ok := w2.LastPromoteOutcome(); !ok || out.Restored {
		t.Fatalf("clean-restart Open-direct must report resumed-in-place; got %+v ok=%v", out, ok)
	}
	var count int
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("clean restart lost committed rows: got %d, want 3", count)
	}
}

func TestOpenDirectCrashSelfSuccessionResumesTail(t *testing.T) {
	// A leased writer that crashes with an unshipped tail and restarts on the same
	// machine AFTER its lease has expired re-enters via Open-direct (not the loop's
	// promote). The tenure proof proves self-succession, so it resumes and keeps the tail
	// — the crash-restart durability guarantee must hold whether the lease was still held
	// (promote path) or already expired (this path) at reopen.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 5; i++ { // unshipped committed tail
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w1) // lease lingers at generation 1, no clean-shutdown marker

	restoreN := installRestoreCounter(t)
	lock.expire() // the lease has lapsed → the reopen acquires directly at Open (Open-direct)

	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if !w2.IsLeader() {
		t.Fatal("w2 should acquire the expired lease directly at Open and become leader")
	}
	if n := restoreN.Load(); n != 0 {
		t.Fatalf("self-succession must resume in place; restoreDBFunc was called %d times", n)
	}
	var count int
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 5 {
		t.Fatalf("Open-direct self-succession lost the local tail: got %d rows, want 5", count)
	}
	// And the recovered tail replicates onward: a forced sync ships it, and a fresh full
	// restore of the replica now sees all five rows.
	if err := w2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	verifyPath := filepath.Join(t.TempDir(), "verify.sqlite3")
	if err := restoreDB(ctx, replicaConfig{}, replicaDir, verifyPath, discardLogger(), nil); err != nil { // raw restore, uncounted
		t.Fatalf("verify restore: %v", err)
	}
	vdb, err := sql.Open("sqlite", verifyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer vdb.Close()
	var replicated int
	if err := vdb.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&replicated); err != nil {
		t.Fatal(err)
	}
	if replicated != 5 {
		t.Fatalf("recovered tail did not replicate: replica restore has %d rows, want 5", replicated)
	}
}

func TestOpenDirectTakeoverRestores(t *testing.T) {
	// The corruption hazard this task closes: after our crash a successor took over,
	// forked the replica lineage, and finished. The returning writer re-entering via
	// Open-direct must restore the replica over its forked local file rather than ship
	// the fork on top of the successor's lineage.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	successorPath := filepath.Join(t.TempDir(), "successor.sqlite3")

	// Our tenure (generation 1): ship [v1..v3], then commit a divergent tail [v4,v5].
	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 5; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w1) // local has 5 rows; replica has 3

	// A successor on another machine takes over the expired lease, extends the *replica*
	// lineage with its own row, and finishes cleanly (releasing the lease).
	lock.expire()
	succ, err := Open(ctx, Config{
		LocalPath: successorPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "other", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := succ.ExecContext(ctx, `INSERT INTO items (name) VALUES ('successor-4')`); err != nil {
		t.Fatal(err)
	}
	if err := succ.Close(); err != nil { // ships the successor row, releases the lease
		t.Fatal(err)
	}

	restoreN := installRestoreCounter(t)

	// We return on the original machine: the lease is free (successor released), so we
	// acquire directly at Open. Our forked local file must be discarded for the replica.
	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if !w2.IsLeader() {
		t.Fatal("w2 should acquire the free lease directly at Open")
	}
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("takeover must restore exactly once; restoreDBFunc was called %d times", n)
	}
	// The successor's clean release reset the generation to 1, so the bare "generation > 1"
	// heuristic would miss this rewind entirely — LastPromoteOutcome catches it.
	if out, ok := w2.LastPromoteOutcome(); !ok || !out.Restored {
		t.Fatalf("Open-direct takeover must report restored; got %+v ok=%v", out, ok)
	}
	var count int
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 4 { // v1,v2,v3 + successor-4 — the replica lineage, not our forked 5
		t.Fatalf("takeover restore has %d rows, want 4 (the successor lineage)", count)
	}
	var forked int
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items WHERE name = 'v5'`).Scan(&forked); err != nil {
		t.Fatal(err)
	}
	if forked != 0 {
		t.Fatal("takeover resumed the forked local tail instead of restoring the replica")
	}
}

func TestOpenFreshFirstWriterReportsRestored(t *testing.T) {
	// A first-ever writer entry — no prior local file — has no resumed tail: its bytes
	// are the replica lineage (or a fresh empty DB), not a kept-in-place history. The
	// outcome API reports it as restored, erring the same conservative direction as the
	// fork guards so a consumer reconciles derived state rather than trusting it blindly.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3") // does not exist yet

	w, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if !w.IsLeader() {
		t.Fatal("fresh writer should acquire the free lease at Open")
	}
	out, ok := w.LastPromoteOutcome()
	if !ok {
		t.Fatal("a writer Open must record a promote outcome")
	}
	if !out.Restored {
		t.Fatalf("fresh first writer entry must report restored; got %+v", out)
	}
	if out.Generation != w.Generation() {
		t.Fatalf("outcome generation %d disagrees with Generation() %d", out.Generation, w.Generation())
	}
}

func TestFollowerReportsNoPromoteOutcome(t *testing.T) {
	// A follower that has never promoted has no writer entry to report: LastPromoteOutcome
	// returns ok=false, so a consumer never mistakes the zero value (Restored=false) for a
	// real resume-in-place decision.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	// A live writer holds the lease so the follower cannot promote.
	writerPath := filepath.Join(t.TempDir(), "writer.sqlite3")
	w, err := Open(ctx, Config{
		LocalPath: writerPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "writer", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	followerPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	f, err := Open(ctx, Config{
		LocalPath: followerPath, BackupTo: replicaDir, Role: RoleFollower,
		Owner: "follower", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if f.IsLeader() {
		t.Fatal("follower must not be leader while the writer holds the lease")
	}
	if out, ok := f.LastPromoteOutcome(); ok {
		t.Fatalf("a follower that never promoted must report no outcome; got %+v ok=%v", out, ok)
	}
}

func TestOpenDirectTakeoverClearsStaleLitestreamState(t *testing.T) {
	// Restore-stale-litestream-state: a
	// returning ex-leader taking the Open-direct restore path must discard its OLD
	// lineage's litestream position, not just the SQLite files. Here the crashed leader
	// left a local L0 sitting SEVERAL txids AHEAD of the replica (WAL frames its monitor
	// captured but had not shipped). After the takeover-restore that stale position must
	// be gone — left in place litestream would resume replication from it and could ship
	// the discarded lineage's tail back over the successor's. INVARIANTS.md #9.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	successorPath := filepath.Join(t.TempDir(), "successor.sqlite3")

	// Our tenure (generation 1): ship [v1..v3], then commit a forked tail captured into
	// LOCAL L0 only. Local L0 now sits several txids ahead of the replica.
	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	captureLocalLTXTail(t, ctx, w1, 4, 5, 6)
	staleLocal := metaMaxLTXTXID(t, localPath)
	simulateCrash(t, w1)

	// A successor on another path takes over the expired lease, extends the replica by a
	// single row (well short of our stale local position), and finishes cleanly.
	lock.expire()
	succ, err := Open(ctx, Config{
		LocalPath: successorPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "other", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := succ.ExecContext(ctx, `INSERT INTO items (name) VALUES ('successor-4')`); err != nil {
		t.Fatal(err)
	}
	if err := succ.Close(); err != nil {
		t.Fatal(err)
	}
	replicaPos, err := probeReplicaTXID(ctx, replicaDir)
	if err != nil {
		t.Fatal(err)
	}
	if staleLocal <= replicaPos {
		t.Fatalf("test setup: local L0 (%d) must be ahead of the replica (%d) to exercise the stale-state hazard",
			staleLocal, replicaPos)
	}

	// We return via Open-direct takeover-restore.
	restoreN := installRestoreCounter(t)
	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !w2.IsLeader() {
		t.Fatal("w2 should acquire the free lease directly at Open")
	}
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("takeover must restore exactly once; restoreDBFunc was called %d times", n)
	}

	// The fix under test: the restore cleared the stale meta directory, so the local
	// position no longer sits ahead of the replica lineage. Before the fix it stayed at
	// the crashed lineage's txid (ahead of the replica) — the shippable fork.
	if got := metaMaxLTXTXID(t, localPath); got > replicaPos {
		t.Fatalf("restore left litestream position stale: local L0 max txid %d is ahead of replica %d "+
			"(the discarded lineage's tail is resumable)", got, replicaPos)
	}

	// Onward replication is correct: post-takeover writes ship, and none of the forked
	// tail ever reaches the replica.
	for i := 6; i <= 7; i++ {
		if _, err := w2.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("post-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w2.Sync(ctx); err != nil {
		t.Fatalf("w2 sync: %v", err)
	}
	if err := w2.Close(); err != nil { // durable flush — checked, unlike the older takeover tests
		t.Fatalf("w2 close: %v", err)
	}
	assertReplicaLineage(t, ctx, replicaDir)
}

func TestOpenDirectAmbiguousSignalRestores(t *testing.T) {
	// When the clean-restart signal cannot be confirmed — here the replica-position probe
	// fails, so we cannot prove the replica is unchanged since our clean close — the guard
	// must fall back to a restore (corruption-safe) and log it, rather than resume blindly.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := w1.Close(); err != nil { // clean close writes the marker (probe still healthy)
		t.Fatal(err)
	}

	// Now blind the replica-position probe so the marker cannot be confirmed on reopen.
	prevProbe := replicaLatestTXIDFunc
	replicaLatestTXIDFunc = func(context.Context, litestream.ReplicaClient) (ltx.TXID, error) {
		return 0, errors.New("probe boom")
	}
	t.Cleanup(func() { replicaLatestTXIDFunc = prevProbe })

	restoreN := installRestoreCounter(t)
	logBuf := &syncBuffer{}

	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute,
		Logger: slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("unconfirmable clean restart must restore; restoreDBFunc was called %d times", n)
	}
	if !strings.Contains(logBuf.String(), "clean-shutdown replica probe failed") {
		t.Fatalf("restore fallback should be logged; log was:\n%s", logBuf.String())
	}
	var count int // the restore still recovers the committed row from the replica
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("restore fallback lost data: got %d rows, want 1", count)
	}
}

// --- Yield lease: voluntary release-on-idle + on-demand promotion (INVARIANTS.md #10) --

// restoreAndCount does a fresh full restore of the replica into dest and returns the row
// count of items. It takes no *testing.T so it is safe to call from a leaser hook running
// on the lease-loop goroutine (t.Fatalf from a non-test goroutine is unsafe).
func restoreAndCount(ctx context.Context, cfg replicaConfig, replicaURL, dest string) (int, error) {
	if err := restoreDB(ctx, cfg, replicaURL, dest, discardLogger(), nil); err != nil {
		return 0, err
	}
	vdb, err := sql.Open("sqlite", dest)
	if err != nil {
		return 0, err
	}
	defer vdb.Close()
	var c int
	err = vdb.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&c)
	return c, err
}

// restoreNames does a fresh full restore of the replica and returns the item names in id
// order, so a test can assert exactly which rows reached the replica.
func restoreNames(t *testing.T, ctx context.Context, replicaURL string) []string {
	t.Helper()
	dest := filepath.Join(t.TempDir(), "verify.sqlite3")
	if err := restoreDB(ctx, replicaConfig{}, replicaURL, dest, discardLogger(), nil); err != nil {
		t.Fatalf("verify restore: %v", err)
	}
	vdb, err := sql.Open("sqlite", dest)
	if err != nil {
		t.Fatal(err)
	}
	defer vdb.Close()
	rows, err := vdb.QueryContext(ctx, `SELECT name FROM items ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got = append(got, n)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestYieldReleasesOnlyAfterReplicaCaughtUp(t *testing.T) {
	// The core safety property: the lock is deleted only after the final sync has caught the
	// replica up to the local tip, so a successor acquiring immediately sees every acked row.
	// An injected (slow) final sync records its completion; the release probe asserts the
	// delete happens strictly after it, and that the replica holds every row at that instant.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	var syncCompleted atomic.Bool
	prevSync := syncAndWaitFunc
	syncAndWaitFunc = func(c context.Context, lsDB *litestream.DB) error {
		if err := prevSync(c, lsDB); err != nil {
			return err
		}
		time.Sleep(30 * time.Millisecond) // widen the window a reorder would fall into
		syncCompleted.Store(true)
		return nil
	}
	t.Cleanup(func() { syncAndWaitFunc = prevSync })

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "w", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Write rows WITHOUT an explicit Sync, so the yield's final sync is what must ship them.
	const n = 8
	for i := 1; i <= n; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	probePath := filepath.Join(t.TempDir(), "at-release.sqlite3")
	var releaseAfterSync atomic.Bool
	var releaseRows atomic.Int64
	var probeErr atomic.Value
	db.leaser.(*fakeLeaser).onRelease = func() {
		releaseAfterSync.Store(syncCompleted.Load())
		if c, err := restoreAndCount(ctx, replicaConfig{}, replicaDir, probePath); err != nil {
			probeErr.Store(err)
		} else {
			releaseRows.Store(int64(c))
		}
	}

	if err := db.YieldLease(ctx); err != nil {
		t.Fatalf("yield: %v", err)
	}
	if err, _ := probeErr.Load().(error); err != nil {
		t.Fatalf("release-time replica probe: %v", err)
	}
	if !releaseAfterSync.Load() {
		t.Fatal("the lock was deleted before the final sync completed")
	}
	if got := releaseRows.Load(); got != n {
		t.Fatalf("replica held %d rows at the moment of release, want %d (release must wait for full sync)", got, n)
	}
	if db.IsLeader() {
		t.Fatal("a yielded instance must be a follower")
	}
}

func TestWriteRacingYieldEitherFencedOrShipped(t *testing.T) {
	// A transaction in flight when the yield starts must not produce an acked-but-unshipped
	// row: the yield fences read-only before its final sync, so a write in that transaction
	// after the fence is rejected (and never reaches the replica), while a row committed
	// before the yield is part of the synced tail. (The racing tx is begun — held open — but
	// does its write only as the yield fences; a tx that already held the SQLite write lock
	// would block litestream's own sync, a different hazard, so the write is what races.)
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "w", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// A row committed before the yield must ship (the "shipped" branch).
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('kept')`); err != nil {
		t.Fatal(err)
	}

	// A transaction begun (in flight) before the yield, holding a connection dialed at the
	// pre-yield generation but no SQLite lock yet.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := db.YieldLease(ctx); err != nil {
		t.Fatalf("yield: %v", err)
	}

	// The fence bumped the connection generation, so the write in this pre-yield tx is
	// rejected onto the lease we just handed back — the exec or the commit fails, and the row
	// never lands (the "fenced" branch).
	_, execErr := tx.ExecContext(ctx, `INSERT INTO items (name) VALUES ('racer')`)
	commitErr := tx.Commit()
	if execErr == nil && commitErr == nil {
		t.Fatal("a write in a transaction that spans the yield fence must be rejected")
	}

	// No acked-but-unshipped row exists: the replica has 'kept' and never 'racer'.
	got := restoreNames(t, ctx, replicaDir)
	if strings.Join(got, ",") != "kept" {
		t.Fatalf("replica after yield = %v, want [kept] (racer must be fenced, never shipped)", got)
	}
}

func TestYieldAbortsOnSyncFailureStaysLeader(t *testing.T) {
	// A final-sync failure (a replica outage mid-yield) aborts atomically: the instance
	// renews to salvage the lease, un-fences, and stays the leader — never a
	// released-but-unsynced half-state, and no OnDemote (it never lost the lease).
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 500 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "w", LeaseTTL: ttl,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}

	var demoted atomic.Bool
	db.OnDemote(func(error) { demoted.Store(true) })

	boom := errors.New("replica outage")
	prevSync := syncAndWaitFunc
	syncAndWaitFunc = func(context.Context, *litestream.DB) error { return boom }
	t.Cleanup(func() { syncAndWaitFunc = prevSync })

	err = db.YieldLease(ctx)
	syncAndWaitFunc = prevSync // restore before later writes/renews
	if err == nil || !errors.Is(err, boom) {
		t.Fatalf("yield must fail with the sync error; got %v", err)
	}
	if !db.IsLeader() {
		t.Fatal("an aborted yield that salvages the lease must remain leader")
	}
	if demoted.Load() {
		t.Fatal("an abort that keeps the lease must NOT fire OnDemote")
	}
	// Un-fenced: writes work again.
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v2')`); err != nil {
		t.Fatalf("leader must accept writes after an aborted yield: %v", err)
	}
	// Renewals continue on the loop: still leader after several ticks.
	time.Sleep(4 * (ttl / 3))
	if !db.IsLeader() {
		t.Fatal("leader must keep renewing after an aborted yield")
	}
}

func TestYieldBoundedByLeaseExpiry(t *testing.T) {
	// A black-holed final sync (a replica that never responds) must not hang the yield past
	// the lease: the sync is bounded by ExpiresAt - TTL/6 like tryRenew. The yield returns
	// before the TTL, and — having eaten the whole safe-renew window — takes the standard
	// demote path (fenced, not leader), never left fenced-but-holding past expiry.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 600 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "w", LeaseTTL: ttl,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}

	var demoted atomic.Bool
	db.OnDemote(func(error) {
		demoted.Store(true)
		// Freeze the post-demote state for the assertions below. The abort-to-demote path
		// sets eager (#10), so under OnDemandPromotion the loop still background-promotes
		// on its next follower tick (TTL/3) — and this demote lands with the lease already
		// expired, so that acquire succeeds immediately and legitimately un-fences the
		// handle. Planting a foreign lease here is race-free: OnDemote fires synchronously
		// on the leaseLoop goroutine inside doYield, so the lock is stolen before the loop
		// can reach that tick.
		lock.steal("thief", time.Minute)
	})

	prevSync := syncAndWaitFunc
	syncAndWaitFunc = func(c context.Context, _ *litestream.DB) error { <-c.Done(); return c.Err() }
	t.Cleanup(func() { syncAndWaitFunc = prevSync })

	start := time.Now()
	err = db.YieldLease(ctx)
	elapsed := time.Since(start)
	syncAndWaitFunc = prevSync

	if err == nil {
		t.Fatal("a black-holed final sync must abort the yield")
	}
	if elapsed >= ttl {
		t.Fatalf("yield blocked %v, past the lease TTL %v — the final sync was not bounded by expiry", elapsed, ttl)
	}
	// The window was fully consumed, so the salvage renew had no time: standard demote.
	if db.IsLeader() {
		t.Fatal("a yield that consumed the whole safe-renew window must not remain a leader")
	}
	if !demoted.Load() {
		t.Fatal("the abort-to-demote path must fire OnDemote (a genuine loss)")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v2')`); err == nil {
		t.Fatal("a demoted instance must be fenced read-only")
	}
}

func TestYieldStolenMidYieldCompletesAsFollower(t *testing.T) {
	// If the lock is stolen after our fresh renew but before the final delete, ReleaseLease
	// returns ErrLeaseNotHeld. The tail is already shipped, so the yield still completes
	// cleanly as a follower and does NOT fire OnDemote (a relinquishment, not a loss).
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "w", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}

	var demoted atomic.Bool
	db.OnDemote(func(error) { demoted.Store(true) })

	// Steal the lock at the moment of release: the If-Match delete then fails.
	db.leaser.(*fakeLeaser).onRelease = func() { lock.steal("thief", time.Minute) }

	if err := db.YieldLease(ctx); err != nil {
		t.Fatalf("a steal after the tail is shipped must still complete the yield cleanly: %v", err)
	}
	if db.IsLeader() {
		t.Fatal("a yielded instance must be a follower")
	}
	if demoted.Load() {
		t.Fatal("a clean yield (even stolen at the release) must NOT fire OnDemote")
	}
}

func TestYieldNotLeader(t *testing.T) {
	// A follower has no lease to hand off.
	lock := &fakeLock{}
	lock.steal("other", time.Minute)
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "f.sqlite3"), BackupTo: "file://" + t.TempDir(),
		Role: RoleFollower, Owner: "f", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.YieldLease(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("YieldLease on a follower must return ErrNotLeader, got %v", err)
	}
}

func TestDoubleYield(t *testing.T) {
	// The first yield hands off; a second is a no-op error (not a leader any more).
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: "file://" + t.TempDir(),
		Role: RoleWriter, Owner: "w", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.YieldLease(ctx); err != nil {
		t.Fatalf("first yield: %v", err)
	}
	if err := db.YieldLease(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("a second yield must return ErrNotLeader, got %v", err)
	}
}

func TestYieldThenImmediateAcquireByPeer(t *testing.T) {
	// The point of yield: a peer acquires immediately, without waiting out the TTL. A long
	// TTL means the only way db2 can get the lease is that the yield freed it — and its
	// restore must contain every row db1 committed before the yield.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "db1.sqlite3"), BackupTo: replicaDir,
		Role: RoleAuto, Owner: "db1", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	if !db1.IsLeader() {
		t.Fatal("db1 should acquire the free lease at Open")
	}
	for _, n := range []string{"a", "b", "c"} {
		if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}

	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "db2.sqlite3"), BackupTo: replicaDir,
		Role: RoleAuto, Owner: "db2", LeaseTTL: time.Minute, OnDemandPromotion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if db2.IsLeader() {
		t.Fatal("db2 should be a follower while db1 holds the lease")
	}

	if err := db1.YieldLease(ctx); err != nil {
		t.Fatalf("yield: %v", err)
	}

	ok, err := db2.TryPromote(ctx)
	if err != nil {
		t.Fatalf("peer promote: %v", err)
	}
	if !ok || !db2.IsLeader() {
		t.Fatal("peer should acquire immediately after the yield (no TTL wait)")
	}
	var count int
	if err := db2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("peer's restore after yield has %d rows, want 3", count)
	}
}

func TestYieldedRepromotesInPlace(t *testing.T) {
	// A cleanly yielded instance that re-promotes with no interim writer resumes in place —
	// it does not re-download the state it just finished syncing. The clean-marker proof (the
	// generation reset by the release makes the self-succession check fail) carries this;
	// LastPromoteOutcome reports resumed-in-place. See INVARIANTS.md #9 (promote extension).
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "w.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "w", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, n := range []string{"v1", "v2", "v3"} {
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.YieldLease(ctx); err != nil {
		t.Fatalf("yield: %v", err)
	}

	restoreN := installRestoreCounter(t)
	ok, err := db.TryPromote(ctx)
	if err != nil {
		t.Fatalf("re-promote: %v", err)
	}
	if !ok || !db.IsLeader() {
		t.Fatal("the yielder should re-promote into the free lease")
	}
	if n := restoreN.Load(); n != 0 {
		t.Fatalf("re-promote with no interim writer must resume in place; restoreDBFunc was called %d times", n)
	}
	if out, ok := db.LastPromoteOutcome(); !ok || out.Restored {
		t.Fatalf("re-promote-in-place must report resumed; got %+v ok=%v", out, ok)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("re-promote lost committed rows: got %d, want 3", count)
	}
}

func TestYieldPeerWroteRepromoteRestores(t *testing.T) {
	// The mirror of the in-place case: if an interim writer advanced the replica after our
	// yield, our clean marker no longer matches the replica tip, so re-promotion restores and
	// picks up the peer's rows rather than resuming a now-stale local file.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()

	db1, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "db1.sqlite3"), BackupTo: replicaDir,
		Role: RoleAuto, Owner: "db1", LeaseTTL: time.Minute,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()
	for _, n := range []string{"v1", "v2", "v3"} {
		if _, err := db1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := db1.YieldLease(ctx); err != nil {
		t.Fatalf("yield: %v", err)
	}

	// A peer acquires the freed lock at Open, writes, and cleanly closes (advancing the
	// replica and deleting the lock).
	db2, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "db2.sqlite3"), BackupTo: replicaDir,
		Role: RoleAuto, Owner: "db2", LeaseTTL: time.Minute, OnDemandPromotion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !db2.IsLeader() {
		t.Fatal("db2 should acquire the freed lock at Open")
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO items (name) VALUES ('peer')`); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	restoreN := installRestoreCounter(t)
	ok, err := db1.TryPromote(ctx)
	if err != nil {
		t.Fatalf("re-promote: %v", err)
	}
	if !ok || !db1.IsLeader() {
		t.Fatal("db1 should re-promote into the freed lock")
	}
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("an interim writer must force a restore; restoreDBFunc was called %d times", n)
	}
	if out, ok := db1.LastPromoteOutcome(); !ok || !out.Restored {
		t.Fatalf("re-promote after a peer wrote must report restored; got %+v ok=%v", out, ok)
	}
	var count int
	if err := db1.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 4 {
		t.Fatalf("re-promote restore must include the peer's row: got %d rows, want 4", count)
	}
}

func TestOnDemandFollowerNeverBackgroundPromotes(t *testing.T) {
	// With OnDemandPromotion set and a FREE lock, a (non-eager) follower must not promote in
	// the background across many ticks; only an explicit TryPromote does.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	ttl := 100 * time.Millisecond

	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "f.sqlite3"), BackupTo: replicaDir,
		Role: RoleFollower, Owner: "f", LeaseTTL: ttl,
		OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.IsLeader() {
		t.Fatal("RoleFollower must open read-only even with a free lock")
	}

	// Several ticks elapse; a passive follower must stay a follower.
	time.Sleep(6 * ttl)
	if db.IsLeader() {
		t.Fatal("an OnDemandPromotion follower must not background-promote a free lock")
	}

	// The explicit write path still promotes.
	ok, err := db.TryPromote(ctx)
	if err != nil {
		t.Fatalf("TryPromote: %v", err)
	}
	if !ok || !db.IsLeader() {
		t.Fatal("explicit TryPromote must still promote under OnDemandPromotion")
	}
}

func TestCrashedLeaderStaysEagerUnderOnDemand(t *testing.T) {
	// The regression guard for on-demand passivity: a crashed ex-leader with an unshipped
	// tail (a tenure sidecar, no clean marker) must NOT go passive — passivity would park
	// the tail until a peer's takeover discarded it (silent loss). It enters eager recovery
	// and keeps BACKGROUND-promoting (no explicit TryPromote), resumes via self-succession,
	// and ships the tail.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	// Short TTL so the follower loop ticks quickly (TTL/3), letting the BACKGROUND promote
	// happen fast; the lease is kept "held" independently via lock.hold below.
	ttl := 300 * time.Millisecond

	w1, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter, Owner: "node",
		LeaseTTL: ttl, OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 5; i++ { // unshipped committed tail
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w1)   // tenure sidecar present, no marker, lease lingers at generation 1
	lock.hold(time.Minute) // keep it "still held" so w2 deterministically opens a follower

	w2, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto, Owner: "node",
		LeaseTTL: ttl, OnDemandPromotion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if w2.IsLeader() {
		t.Fatal("w2 must open as a follower while the stale lease is held")
	}

	restoreN := installRestoreCounter(t)
	lock.expire() // the lease lapses; an EAGER follower's background loop must still re-acquire

	waitFor(t, 5*time.Second, w2.IsLeader, "eager follower to background-promote after expiry")

	if n := restoreN.Load(); n != 0 {
		t.Fatalf("self-succession recovery must resume in place; restoreDBFunc was called %d times", n)
	}
	var count int
	if err := w2.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 5 {
		t.Fatalf("eager recovery lost the unshipped tail: got %d rows, want 5", count)
	}
	// The recovered tail ships onward.
	if err := w2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(restoreNames(t, ctx, replicaDir)); got != 5 {
		t.Fatalf("recovered tail did not replicate: fresh restore has %d rows, want 5", got)
	}
}

// --- The position sidecar of a follower's local file (INVARIANTS.md #6 and #9) -----------

// replicaPos reads the position sidecar beside localPath.
func replicaPos(localPath string) (ltx.TXID, bool) {
	return readCleanShutdown(localPath + ".replicapos")
}

// installCopyFailSwitch routes advanceFollowFileFunc through a switch. Once the flag is
// set, the real advance runs and its follow file is then removed, so the publish of the
// refresh fails at the copy.
func installCopyFailSwitch(t *testing.T) *atomic.Bool {
	t.Helper()
	var fail atomic.Bool
	prev := advanceFollowFileFunc
	advanceFollowFileFunc = func(ctx context.Context, cfg replicaConfig, url, followPath string, target ltx.TXID) (ltx.TXID, error) {
		reached, err := prev(ctx, cfg, url, followPath, target)
		if err == nil && fail.Load() {
			if rerr := removeLocalDBFiles(followPath); rerr != nil {
				return 0, rerr
			}
		}
		return reached, err
	}
	t.Cleanup(func() { advanceFollowFileFunc = prev })
	return &fail
}

func TestFollowerRestoreWritesReplicaPos(t *testing.T) {
	// A follower that restores a missing local file from BackupTo records the replica
	// position that the file holds. A restore from another RestoreFrom, or after a failed
	// probe, records none, and no stale sidecar of a former file survives either.
	cases := []struct {
		name       string
		other      bool // restore from a RestoreFrom other than BackupTo
		probeFails bool
		wantPos    bool
	}{
		{name: "restore from BackupTo", wantPos: true},
		{name: "restore from another RestoreFrom", other: true},
		{name: "restore after a failed probe", probeFails: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var restoreFrom string
			if tc.other {
				// An unleased writer fills another replica, before any fake leaser exists.
				otherDir := t.TempDir()
				w, err := Open(ctx, Config{
					LocalPath:  filepath.Join(t.TempDir(), "other.sqlite3"),
					BackupTo:   "file://" + otherDir,
					Migrations: []string{itemsSchema},
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.ExecContext(ctx, `INSERT INTO items (name) VALUES ('other')`); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				restoreFrom = "file://" + otherDir
			}
			replicaDir, insert := startIncrementalLeader(t)
			insert("v1")
			want, err := probeReplicaTXID(ctx, "file://"+replicaDir)
			if err != nil {
				t.Fatal(err)
			}

			localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
			if err := writeCleanShutdown(localPath+".replicapos", 999); err != nil { // a former file's sidecar
				t.Fatal(err)
			}
			if tc.probeFails {
				prev := replicaLatestTXIDFunc
				replicaLatestTXIDFunc = func(context.Context, litestream.ReplicaClient) (ltx.TXID, error) {
					return 0, errors.New("probe boom")
				}
				t.Cleanup(func() { replicaLatestTXIDFunc = prev })
			}
			f, err := Open(ctx, Config{
				LocalPath: localPath, BackupTo: "file://" + replicaDir, RestoreFrom: restoreFrom,
				Role: RoleFollower, Owner: "follower", LeaseTTL: time.Minute,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			var n int
			if err := f.QueryRowContext(ctx, `SELECT count(*) FROM items`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Fatalf("the restored follower has %d rows, want 1", n)
			}
			pos, ok := replicaPos(localPath)
			if tc.wantPos && (!ok || pos != want) {
				t.Fatalf("replica position = (%d, %v), want (%d, true)", pos, ok, want)
			}
			if !tc.wantPos && ok {
				t.Fatalf("replica position = %d, want none", pos)
			}
		})
	}
}

func TestFollowerRefreshWritesReplicaPos(t *testing.T) {
	// A refresh that publishes records the position that it reached.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")
	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	f, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: "file://" + replicaDir,
		Role: RoleFollower, Owner: "follower", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	insert("v2")
	if advanced, err := f.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("Refresh = (%v, %v), want (true, nil)", advanced, err)
	}
	want, err := probeReplicaTXID(ctx, "file://"+replicaDir)
	if err != nil {
		t.Fatal(err)
	}
	pos, ok := replicaPos(localPath)
	if runtime.GOOS == "windows" { // no directory sync, so no position
		if ok {
			t.Fatalf("replica position on Windows = %d, want an unreadable sidecar", pos)
		}
		return
	}
	if !ok || pos != want {
		t.Fatalf("replica position = (%d, %v), want (%d, true)", pos, ok, want)
	}
}

func TestFailedCopyKeepsReplicaPos(t *testing.T) {
	// A publish that fails at the copy leaves the old position with the old file.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")
	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	f, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: "file://" + replicaDir,
		Role: RoleFollower, Owner: "follower", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	before, ok := replicaPos(localPath)
	if !ok {
		t.Fatal("the restored follower has no replica position")
	}

	fail := installCopyFailSwitch(t)
	fail.Store(true)
	insert("v2")
	if _, err := f.Refresh(ctx); err == nil || !strings.Contains(err.Error(), "copy follow file") {
		t.Fatalf("Refresh error = %v, want a failed copy", err)
	}
	if after, ok := replicaPos(localPath); !ok || after != before {
		t.Fatalf("replica position after a failed copy = (%d, %v), want (%d, true)", after, ok, before)
	}
}

func TestFailedPublishLeavesEmptyReplicaPos(t *testing.T) {
	// A publish that fails after the sidecar is emptied leaves a sidecar that proves
	// nothing. A non-empty directory at the -txid path makes the replace fail.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")
	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	f, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: "file://" + replicaDir,
		Role: RoleFollower, Owner: "follower", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, ok := replicaPos(localPath); !ok {
		t.Fatal("the restored follower has no replica position")
	}

	if err := os.MkdirAll(filepath.Join(localPath+"-txid", "obstruction"), 0o755); err != nil {
		t.Fatal(err)
	}
	insert("v2")
	if _, err := f.Refresh(ctx); err == nil || !strings.Contains(err.Error(), "clear local files") {
		t.Fatalf("Refresh error = %v, want a failed replace", err)
	}
	if pos, ok := replicaPos(localPath); ok {
		t.Fatalf("replica position after a failed publish = %d, want an unreadable sidecar", pos)
	}
}

func TestWritableOpenRemovesReplicaPos(t *testing.T) {
	// Every writable open removes the position sidecar, because local writes make it false.
	ctx := context.Background()
	cases := []struct {
		name string
		open func(t *testing.T, localPath string) *DB
	}{
		{
			name: "Open as a leader",
			open: func(t *testing.T, localPath string) *DB {
				installFakeLeaser(t, &fakeLock{})
				if err := precreateWAL(ctx, localPath); err != nil {
					t.Fatal(err)
				}
				if err := writeCleanShutdown(localPath+".replicapos", 0); err != nil {
					t.Fatal(err)
				}
				db, err := Open(ctx, Config{
					LocalPath: localPath, BackupTo: "file://" + t.TempDir(), Role: RoleWriter,
					Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
				})
				if err != nil {
					t.Fatal(err)
				}
				return db
			},
		},
		{
			name: "a promotion",
			open: func(t *testing.T, localPath string) *DB {
				replicaDir := "file://" + t.TempDir()
				installFakeLeaser(t, &fakeLock{})
				w, err := Open(ctx, Config{
					LocalPath: filepath.Join(t.TempDir(), "writer.sqlite3"), BackupTo: replicaDir,
					Role: RoleWriter, Owner: "writer", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
				})
				if err != nil {
					t.Fatal(err)
				}
				f, err := Open(ctx, Config{
					LocalPath: localPath, BackupTo: replicaDir, Role: RoleFollower,
					Owner: "node", LeaseTTL: time.Minute,
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := replicaPos(localPath); !ok {
					t.Fatal("test setup: the restored follower has no replica position")
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				if promoted, err := f.TryPromote(ctx); err != nil || !promoted {
					t.Fatalf("TryPromote = (%v, %v), want (true, nil)", promoted, err)
				}
				return f
			},
		},
		{
			name: "an unleased writer",
			open: func(t *testing.T, localPath string) *DB {
				if err := precreateWAL(ctx, localPath); err != nil {
					t.Fatal(err)
				}
				if err := writeCleanShutdown(localPath+".replicapos", 0); err != nil {
					t.Fatal(err)
				}
				db, err := Open(ctx, Config{
					LocalPath: localPath, BackupTo: "file://" + t.TempDir(), Migrations: []string{itemsSchema},
				})
				if err != nil {
					t.Fatal(err)
				}
				return db
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			db := tc.open(t, localPath)
			defer db.Close()
			if !db.IsLeader() {
				t.Fatal("the instance must be the writer")
			}
			if _, err := os.Stat(localPath + ".replicapos"); !os.IsNotExist(err) {
				t.Fatalf("a writable open left the replica position sidecar: stat error %v", err)
			}
		})
	}
}

// openKeptFollower opens a follower over localPath against replicaDir, with a long lease
// TTL so its loop never promotes during a test.
func openKeptFollower(t *testing.T, localPath, replicaDir string) *DB {
	t.Helper()
	f, err := Open(context.Background(), Config{
		LocalPath: localPath, BackupTo: replicaDir,
		Role: RoleFollower, Owner: "follower", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// countItems returns the number of rows in items.
func countItems(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(context.Background(), `SELECT count(*) FROM items`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// installAdvanceCounter routes advanceFollowFileFunc through a call counter that still
// runs the real advance.
func installAdvanceCounter(t *testing.T) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	prev := advanceFollowFileFunc
	advanceFollowFileFunc = func(ctx context.Context, cfg replicaConfig, url, followPath string, target ltx.TXID) (ltx.TXID, error) {
		n.Add(1)
		return prev(ctx, cfg, url, followPath, target)
	}
	t.Cleanup(func() { advanceFollowFileFunc = prev })
	return &n
}

func TestReopenedFollowerRefreshSeesMissedWrites(t *testing.T) {
	// A follower reopens a kept copy after a peer wrote. It seeds from the position
	// sidecar, so its first Refresh brings the rows that the copy lacks.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")
	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	f := openKeptFollower(t, localPath, "file://"+replicaDir)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	insert("v2")
	f = openKeptFollower(t, localPath, "file://"+replicaDir)
	defer f.Close()
	if advanced, err := f.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("first Refresh of a reopened kept copy = (%v, %v), want (true, nil)", advanced, err)
	}
	if n := countItems(t, f); n != 2 {
		t.Fatalf("after the first Refresh the follower sees %d rows, want 2", n)
	}
}

func TestReopenedCleanLeaderAsFollowerSeesMissedWrites(t *testing.T) {
	// A former leader that closed cleanly reopens as a follower after a peer wrote. It
	// seeds from its clean marker, so its first Refresh brings the rows of the peer.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	a, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, `INSERT INTO items (name) VALUES ('a1')`); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil { // clean close: the marker and the tenure sidecar stay
		t.Fatal(err)
	}

	b, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "peer.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "peer", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, err := b.ExecContext(ctx, `INSERT INTO items (name) VALUES ('b1')`); err != nil {
		t.Fatal(err)
	}
	if err := b.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	a = openKeptFollower(t, localPath, replicaDir)
	defer a.Close()
	if advanced, err := a.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("first Refresh of a former leader = (%v, %v), want (true, nil)", advanced, err)
	}
	var n int
	if err := a.QueryRowContext(ctx, `SELECT count(*) FROM items WHERE name = 'b1'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatal("after the first Refresh the former leader does not see the row of the peer")
	}
}

func TestReopenedFollowerRefreshNoOpWhenCurrent(t *testing.T) {
	// A follower reopens a kept copy whose sidecar equals the replica position. Its first
	// Refresh returns false and fetches nothing.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")
	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	f := openKeptFollower(t, localPath, "file://"+replicaDir)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	advances := installAdvanceCounter(t)
	f = openKeptFollower(t, localPath, "file://"+replicaDir)
	defer f.Close()
	if advanced, err := f.Refresh(ctx); err != nil || advanced {
		t.Fatalf("first Refresh of a current kept copy = (%v, %v), want (false, nil)", advanced, err)
	}
	if n := advances.Load(); n != 0 {
		t.Fatalf("a current kept copy fetched: advanceFollowFileFunc was called %d times", n)
	}
}

func TestReopenedUnprovenFileRefreshFetches(t *testing.T) {
	// A follower reopens a local file with no proof: no position sidecar, no clean marker and no
	// tenure sidecar. It seeds 0, so its first Refresh fetches the replica.
	ctx := context.Background()
	replicaDir, insert := startIncrementalLeader(t)
	insert("v1")

	localPath := filepath.Join(t.TempDir(), "follower.sqlite3")
	local, err := sql.Open("sqlite", localPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`PRAGMA journal_mode=WAL`, itemsSchema, `INSERT INTO items (name) VALUES ('local')`} {
		if _, err := local.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err := local.Close(); err != nil {
		t.Fatal(err)
	}

	f := openKeptFollower(t, localPath, "file://"+replicaDir)
	defer f.Close()
	if advanced, err := f.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("first Refresh of an unproven file = (%v, %v), want (true, nil)", advanced, err)
	}
	var name string
	if err := f.QueryRowContext(ctx, `SELECT group_concat(name) FROM items`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if name != "v1" {
		t.Fatalf("after the first Refresh the follower reads %q, want the replica rows %q", name, "v1")
	}
}

func TestReopenedCrashedLeaderAsFollowerSeedsFromReplica(t *testing.T) {
	// A crashed former leader (a tenure sidecar, no clean marker) reopens as a follower.
	// It seeds from the replica, as before, so a refresh against an unchanged replica
	// keeps the unshipped tail of its local file for the next writer entry.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := w.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 4; i <= 5; i++ { // the unshipped tail
		if _, err := w.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w)
	lock.hold(time.Minute) // the stale lease is still held, so the reopen is a follower

	f, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if f.IsLeader() {
		t.Fatal("the reopen must be a follower while the stale lease is held")
	}
	if advanced, err := f.Refresh(ctx); err != nil || advanced {
		t.Fatalf("first Refresh of a crashed former leader = (%v, %v), want (false, nil)", advanced, err)
	}
	if n := countItems(t, f); n != 5 {
		t.Fatalf("the crashed former leader serves %d rows, want its 5 with the unshipped tail", n)
	}
}

func TestNewFollowerSeesWriteBetweenRestoreAndSeed(t *testing.T) {
	// A peer writes after the restore of a new follower and before its seeding. The
	// follower seeds from the position that the restore recorded, so its first Refresh
	// sees the write. The write runs in the last progress callback of the restore.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	w, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "leader.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "leader", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := w.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	var peerErr error
	f, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "follower.sqlite3"), BackupTo: replicaDir,
		Role: RoleFollower, Owner: "follower", LeaseTTL: time.Minute,
		OnRestoreProgress: func(applied, total int64) {
			if total == 0 || applied < total {
				return
			}
			once.Do(func() {
				if _, peerErr = w.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v2')`); peerErr == nil {
					peerErr = w.Sync(ctx)
				}
			})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	once.Do(func() {}) // orders the read of peerErr after the callback
	if peerErr != nil {
		t.Fatalf("peer write: %v", peerErr)
	}
	if n := countItems(t, f); n != 1 {
		t.Fatalf("test setup: the restore holds %d rows, want 1 (the peer wrote after it)", n)
	}
	if advanced, err := f.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("first Refresh = (%v, %v), want (true, nil)", advanced, err)
	}
	if n := countItems(t, f); n != 2 {
		t.Fatalf("after the first Refresh the follower sees %d rows, want 2", n)
	}
}

// --- A file with no tenure sidecar proves that it is current before it leads (#9) -------

// writeAsPeer opens a writer on a new local path, inserts names, and closes cleanly, so
// the replica advances and the lease is free again.
func writeAsPeer(t *testing.T, replicaDir string, names ...string) {
	t.Helper()
	ctx := context.Background()
	p, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "peer.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "peer", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if _, err := p.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeUnprovenFile creates a local database at path outside s3lite, with one row.
func writeUnprovenFile(t *testing.T, path, name string) {
	t.Helper()
	ctx := context.Background()
	local, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	for _, q := range []string{`PRAGMA journal_mode=WAL`, itemsSchema} {
		if _, err := local.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := local.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, name); err != nil {
		t.Fatal(err)
	}
}

// openNodeWriter opens the instance "node" over localPath as RoleAuto, inserts its own
// row, and returns it. It fails the test when the instance does not lead.
func openNodeWriter(t *testing.T, localPath, replicaDir string, cfg Config) *DB {
	t.Helper()
	cfg.LocalPath, cfg.BackupTo, cfg.Role, cfg.Owner, cfg.LeaseTTL = localPath, replicaDir, RoleAuto, "node", time.Minute
	cfg.Migrations = []string{itemsSchema}
	db, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !db.IsLeader() {
		t.Fatal("the instance must take the free lease at Open")
	}
	return db
}

// itemNames returns the names in items, in id order.
func itemNames(t *testing.T, db *DB) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `SELECT name FROM items ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got = append(got, n)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

// assertWriterEntry checks the restore count and the outcome of a writer entry at Open.
func assertWriterEntry(t *testing.T, db *DB, restores int64, wantRestores int64) {
	t.Helper()
	if restores != wantRestores {
		t.Fatalf("restoreDBFunc was called %d times, want %d", restores, wantRestores)
	}
	out, ok := db.LastPromoteOutcome()
	if !ok || out.Restored != (wantRestores > 0) {
		t.Fatalf("LastPromoteOutcome = %+v ok=%v, want Restored=%v", out, ok, wantRestores > 0)
	}
}

// finishNode inserts the row of node, closes it, and checks that a new instance
// restores exactly want from the replica.
func finishNode(t *testing.T, db *DB, replicaDir string, want ...string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), `INSERT INTO items (name) VALUES ('node')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	want = append(want, "node")
	if got := restoreNames(t, context.Background(), replicaDir); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("a new instance restores %v, want %v", got, want)
	}
}

func TestOpenDirectKeptCopyStaleRestores(t *testing.T) {
	// A kept copy takes the lease at Open after a peer wrote. Its sidecar is behind the
	// replica, so Open restores before it leads.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeAsPeer(t, replicaDir, "p1")
	if err := openKeptFollower(t, localPath, replicaDir).Close(); err != nil {
		t.Fatal(err)
	}
	writeAsPeer(t, replicaDir, "p2")

	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, localPath, replicaDir, Config{})
	assertWriterEntry(t, db, restoreN.Load(), 1)
	if got := strings.Join(itemNames(t, db), ","); got != "p1,p2" {
		t.Fatalf("after the restore the writer reads %s, want p1,p2", got)
	}
	finishNode(t, db, replicaDir, "p1", "p2")
}

func TestOpenDirectKeptCopyCurrentResumes(t *testing.T) {
	// A kept copy whose sidecar equals the replica position takes the lease at Open and
	// resumes in place.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeAsPeer(t, replicaDir, "p1")
	if err := openKeptFollower(t, localPath, replicaDir).Close(); err != nil {
		t.Fatal(err)
	}

	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, localPath, replicaDir, Config{})
	assertWriterEntry(t, db, restoreN.Load(), 0)
	finishNode(t, db, replicaDir, "p1")
}

func TestOpenDirectKeptCopyOfEmptyReplicaRestores(t *testing.T) {
	// A follower kept a copy of an empty replica, so its sidecar holds 0. A peer then
	// wrote. The kept copy takes the lease at Open and restores.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	if err := openKeptFollower(t, localPath, replicaDir).Close(); err != nil {
		t.Fatal(err)
	}
	if pos, ok := replicaPos(localPath); !ok || pos != 0 {
		t.Fatalf("test setup: replica position = (%d, %v), want (0, true)", pos, ok)
	}
	writeAsPeer(t, replicaDir, "p1")

	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, localPath, replicaDir, Config{})
	assertWriterEntry(t, db, restoreN.Load(), 1)
	finishNode(t, db, replicaDir, "p1")
}

func TestOpenDirectKeptCopyProbeFailureRestores(t *testing.T) {
	// A kept copy is current, but the probe at Open fails. Without the proof Open restores.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeAsPeer(t, replicaDir, "p1")
	if err := openKeptFollower(t, localPath, replicaDir).Close(); err != nil {
		t.Fatal(err)
	}

	prev := replicaLatestTXIDFunc
	replicaLatestTXIDFunc = func(context.Context, litestream.ReplicaClient) (ltx.TXID, error) {
		return 0, errors.New("probe boom")
	}
	t.Cleanup(func() { replicaLatestTXIDFunc = prev })
	restoreN := installRestoreCounter(t)
	logBuf := &syncBuffer{}
	db := openNodeWriter(t, localPath, replicaDir, Config{
		Logger: slog.New(slog.NewTextHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})),
	})
	assertWriterEntry(t, db, restoreN.Load(), 1)
	if !strings.Contains(logBuf.String(), "probe boom") {
		t.Fatalf("the failed probe must be logged; log was:\n%s", logBuf.String())
	}
	finishNode(t, db, replicaDir, "p1")
}

func TestOpenDirectUnprovenFileOnEmptyReplicaResumes(t *testing.T) {
	// A local file with no position sidecar and no tenure sidecar takes the lease at Open over an
	// empty replica. It is a first writer, so it resumes in place.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeUnprovenFile(t, localPath, "local")

	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, localPath, replicaDir, Config{})
	assertWriterEntry(t, db, restoreN.Load(), 0)
	finishNode(t, db, replicaDir, "local")
}

func TestOpenDirectUnprovenFileOnFilledReplicaRestores(t *testing.T) {
	// A local file with no position sidecar and no tenure sidecar takes the lease at Open over a
	// replica that holds transactions. Nothing proves the file current, so Open restores.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeAsPeer(t, replicaDir, "p1")
	writeUnprovenFile(t, localPath, "local")

	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, localPath, replicaDir, Config{})
	assertWriterEntry(t, db, restoreN.Load(), 1)
	if got := strings.Join(itemNames(t, db), ","); got != "p1" {
		t.Fatalf("after the restore the writer reads %s, want p1", got)
	}
	finishNode(t, db, replicaDir, "p1")
}

func TestOpenRestoreThenPeerWriteRestoresAgain(t *testing.T) {
	// A peer writes between the restore of a missing file and the lease of the same Open.
	// The restored file is behind its sidecar's replica, so Open restores again before it
	// leads. The peer writes and releases in the last progress callback of the restore.
	installFakeLeaser(t, &fakeLock{})
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	peer, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "peer.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "peer", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ExecContext(ctx, `INSERT INTO items (name) VALUES ('p1')`); err != nil {
		t.Fatal(err)
	}
	if err := peer.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	var once sync.Once
	var peerErr error
	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, filepath.Join(t.TempDir(), "node.sqlite3"), replicaDir, Config{
		OnRestoreProgress: func(applied, total int64) {
			if total == 0 || applied < total {
				return
			}
			once.Do(func() {
				if _, peerErr = peer.ExecContext(ctx, `INSERT INTO items (name) VALUES ('p2')`); peerErr == nil {
					peerErr = peer.Close() // ships p2 and frees the lease
				}
			})
		},
	})
	once.Do(func() {}) // orders the read of peerErr after the callback
	if peerErr != nil {
		t.Fatalf("peer write: %v", peerErr)
	}
	assertWriterEntry(t, db, restoreN.Load(), 1)
	if got := strings.Join(itemNames(t, db), ","); got != "p1,p2" {
		t.Fatalf("after the second restore the writer reads %s, want p1,p2", got)
	}
	finishNode(t, db, replicaDir, "p1", "p2")
}

// --- A restore at Open keeps the local file until its download has finished (#6) --------

// readLocalNames opens localPath read-only with a connection outside s3lite and returns
// the names in items, in id order, joined by commas.
func readLocalNames(localPath string) (string, error) {
	db, err := sql.Open("sqlite", "file:"+localPath+"?mode=ro")
	if err != nil {
		return "", err
	}
	defer db.Close()
	var names sql.NullString
	if err := db.QueryRow(`SELECT group_concat(name) FROM (SELECT name FROM items ORDER BY id)`).Scan(&names); err != nil {
		return "", err
	}
	return names.String, nil
}

// localState returns the files and directories beside localPath, which a test keeps
// alone in its directory. Each file maps to the sha256 of its content, and each directory
// to "dir". The fresh file of a replace, <LocalPath>.restoring, is left out. The -shm
// file maps to "present", because a reader writes it.
func localState(t *testing.T, localPath string) map[string]string {
	t.Helper()
	dir := filepath.Dir(localPath)
	fresh := filepath.Base(localPath) + ".restoring"
	state := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		switch {
		case rel == ".":
			return nil
		case strings.HasPrefix(rel, fresh):
			return nil
		case d.IsDir():
			state[rel] = "dir"
		case strings.HasSuffix(rel, "-shm"):
			state[rel] = "present"
		default:
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			state[rel] = fmt.Sprintf("%x", sha256.Sum256(data))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read the local state: %v", err)
	}
	return state
}

// assertLocalState checks that the files beside localPath equal want, by localState.
func assertLocalState(t *testing.T, localPath string, want map[string]string) {
	t.Helper()
	got := localState(t, localPath)
	for name, w := range want {
		if g, ok := got[name]; !ok {
			t.Errorf("%s is gone, want it unchanged", name)
		} else if g != w {
			t.Errorf("%s changed", name)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("%s is new, want no new file", name)
		}
	}
}

// crashAfterTakeover leaves a crashed former leader at localPath. Its file holds v1 to
// v5, with a tenure sidecar and litestream state. The replica holds v1 to v3 and the row
// successor-4 of a successor that released the lease. So the next Open of localPath that
// takes the lease restores over the file.
func crashAfterTakeover(t *testing.T, lock *fakeLock, localPath, replicaDir string) {
	t.Helper()
	ctx := context.Background()
	w := openFormerLeader(t, localPath, replicaDir, "v1", "v2", "v3")
	if err := w.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"v4", "v5"} {
		if _, err := w.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w)
	lock.expire()
	writeAsPeer(t, replicaDir, "successor-4")
	if got, err := readLocalNames(localPath); err != nil || got != "v1,v2,v3,v4,v5" {
		t.Fatalf("test setup: the local file reads (%q, %v), want v1 to v5", got, err)
	}
}

func TestOpenRestoreKeepsLiveFileUntilRestored(t *testing.T) {
	// A file with no proof takes the lease at Open over a filled replica, so Open restores
	// over it. The live file keeps its row until the download has finished: when the
	// restore starts, and at every progress sample of the download.
	installFakeLeaser(t, &fakeLock{})
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeAsPeer(t, replicaDir, "p1")
	writeUnprovenFile(t, localPath, "local")

	var mu sync.Mutex
	var checks int
	var failures []string
	check := func(when string) {
		got, err := readLocalNames(localPath)
		mu.Lock()
		defer mu.Unlock()
		checks++
		if err != nil || got != "local" {
			failures = append(failures, fmt.Sprintf("%s: the live file reads (%q, %v), want local", when, got, err))
		}
	}
	prev := restoreDBFunc
	restoreDBFunc = func(ctx context.Context, cfg replicaConfig, url, dest string, logger *slog.Logger, onProgress func(applied, total int64)) error {
		check("when the restore starts")
		return prev(ctx, cfg, url, dest, logger, onProgress)
	}
	t.Cleanup(func() { restoreDBFunc = prev })

	db := openNodeWriter(t, localPath, replicaDir, Config{
		OnRestoreProgress: func(applied, total int64) {
			check(fmt.Sprintf("at the progress sample %d of %d", applied, total))
		},
	})
	mu.Lock()
	if checks < 2 {
		t.Errorf("the live file was checked %d times, want at the start and at a progress sample", checks)
	}
	for _, f := range failures {
		t.Error(f)
	}
	mu.Unlock()
	if got := strings.Join(itemNames(t, db), ","); got != "p1" {
		t.Fatalf("after the restore the writer reads %s, want p1", got)
	}
	finishNode(t, db, replicaDir, "p1")
}

func TestOpenRestoreFailureKeepsLiveFile(t *testing.T) {
	// A crashed former leader takes the lease at Open after a takeover, so Open restores
	// over its file. A restore that fails, or that the caller cancels during the
	// download, fails Open and leaves the live file and every sidecar unchanged. That
	// holds also when the cancelled download still finishes and returns no error. real
	// runs the real restore with the context that it gets.
	cases := []struct {
		name    string
		restore func(ctx context.Context, cancel context.CancelFunc, real func(context.Context) error) error
	}{
		{
			name: "the restore fails",
			restore: func(context.Context, context.CancelFunc, func(context.Context) error) error {
				return errors.New("restore boom")
			},
		},
		{
			name: "the restore is cancelled during the download",
			restore: func(ctx context.Context, cancel context.CancelFunc, _ func(context.Context) error) error {
				cancel()
				<-ctx.Done()
				return ctx.Err()
			},
		},
		{
			name: "the restore is cancelled and still finishes the download",
			restore: func(ctx context.Context, cancel context.CancelFunc, real func(context.Context) error) error {
				cancel()
				return real(context.WithoutCancel(ctx))
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			replicaDir := "file://" + t.TempDir()
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			crashAfterTakeover(t, lock, localPath, replicaDir)
			before := localState(t, localPath)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			prev := restoreDBFunc
			restoreDBFunc = func(ctx context.Context, cfg replicaConfig, url, dest string, logger *slog.Logger, onProgress func(applied, total int64)) error {
				return tc.restore(ctx, cancel, func(ctx context.Context) error {
					return prev(ctx, cfg, url, dest, logger, onProgress)
				})
			}
			t.Cleanup(func() { restoreDBFunc = prev })

			db, err := Open(ctx, Config{
				LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
				Owner: "node", LeaseTTL: time.Minute,
			})
			if err == nil {
				_ = db.Close()
				t.Fatal("Open succeeded, want the error of the restore")
			}
			assertLocalState(t, localPath, before)
			if got, err := readLocalNames(localPath); err != nil || got != "v1,v2,v3,v4,v5" {
				t.Fatalf("after the failed restore the local file reads (%q, %v), want v1 to v5", got, err)
			}
		})
	}
}

func TestOpenRestoreClearsALeftoverTemp(t *testing.T) {
	// A crash during an earlier restore left the temporary file of a replace. Open clears
	// it and restores, both at the first restore of a missing file and at a restore over
	// a local file.
	cases := []struct {
		name      string
		localFile bool
	}{
		{name: "the first restore"},
		{name: "a restore over a local file", localFile: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			installFakeLeaser(t, &fakeLock{})
			replicaDir := "file://" + t.TempDir()
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			writeAsPeer(t, replicaDir, "p1")
			if tc.localFile {
				writeUnprovenFile(t, localPath, "local")
			}
			for _, p := range []string{localPath + ".restoring", localPath + ".restoring-wal"} {
				if err := os.WriteFile(p, []byte("a partial restore"), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			restoreN := installRestoreCounter(t)
			db := openNodeWriter(t, localPath, replicaDir, Config{})
			wantRestores := int64(0) // the first restore calls restoreDB itself
			if tc.localFile {
				wantRestores = 1
			}
			if n := restoreN.Load(); n != wantRestores {
				t.Fatalf("restoreDBFunc was called %d times, want %d", n, wantRestores)
			}
			if got := strings.Join(itemNames(t, db), ","); got != "p1" {
				t.Fatalf("after the restore the writer reads %s, want p1", got)
			}
			for _, p := range []string{localPath + ".restoring", localPath + ".restoring-wal"} {
				if _, err := os.Stat(p); !os.IsNotExist(err) {
					t.Fatalf("the leftover %s survived the restore: stat error %v", filepath.Base(p), err)
				}
			}
			finishNode(t, db, replicaDir, "p1")
		})
	}
}

// --- A published refresh ends the former tenure (#9) -------------------------------------

// assertFormerTenureState checks whether the tenure sidecar, the clean marker and the
// litestream state of localPath are present.
func assertFormerTenureState(t *testing.T, localPath string, wantLeaseGen, wantMarker, wantMeta bool) {
	t.Helper()
	for _, c := range []struct {
		what string
		path string
		want bool
	}{
		{"tenure sidecar", localPath + ".leasegen", wantLeaseGen},
		{"clean marker", localPath + ".cleanshutdown", wantMarker},
		{"litestream state", litestreamMetaPath(localPath), wantMeta},
	} {
		_, err := os.Stat(c.path)
		if got := err == nil; got != c.want {
			t.Fatalf("%s present = %v, want %v (stat error %v)", c.what, got, c.want, err)
		}
	}
}

// openFormerLeader opens the instance "node" over localPath as a writer, inserts names,
// and returns it.
func openFormerLeader(t *testing.T, localPath, replicaDir string, names ...string) *DB {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter,
		Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// openPeerWriter opens a writer "peer" on a new local path that keeps the lease, inserts
// names, and syncs them.
func openPeerWriter(t *testing.T, replicaDir string, names ...string) *DB {
	t.Helper()
	ctx := context.Background()
	p, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "peer.sqlite3"), BackupTo: replicaDir,
		Role: RoleWriter, Owner: "peer", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	peerInsert(t, p, names...)
	return p
}

// peerInsert inserts names on a writer and syncs them to the replica.
func peerInsert(t *testing.T, p *DB, names ...string) {
	t.Helper()
	ctx := context.Background()
	for _, n := range names {
		if _, err := p.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Sync(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestFollowerRefreshClearsFormerTenureState(t *testing.T) {
	// A former leader that refreshes as a follower publishes the replica over its file.
	// The publish removes the tenure sidecar, the clean marker and the litestream state,
	// because they describe the replaced file.
	installFakeLeaser(t, &fakeLock{})
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil {
		t.Fatal(err)
	}
	assertFormerTenureState(t, localPath, true, true, true)
	peer := openPeerWriter(t, replicaDir, "b1")
	defer peer.Close()

	f := openKeptFollower(t, localPath, replicaDir)
	defer f.Close()
	if advanced, err := f.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("Refresh = (%v, %v), want (true, nil)", advanced, err)
	}
	assertFormerTenureState(t, localPath, false, false, false)
}

func TestOpenDirectRefreshedFormerLeaderRestores(t *testing.T) {
	// A former leader refreshed as a follower, so its file is a kept copy. A peer that
	// took the lease after a clean release writes and crashes, so the next lease
	// generation is one above the generation that the former leader recorded. The
	// refresh removed that record, so the former leader proves its file by the sidecar,
	// finds it behind, and restores instead of resuming.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil { // generation 1, released
		t.Fatal(err)
	}
	peer := openPeerWriter(t, replicaDir, "b1") // generation 1 again

	f := openKeptFollower(t, localPath, replicaDir)
	if advanced, err := f.Refresh(ctx); err != nil || !advanced {
		t.Fatalf("Refresh = (%v, %v), want (true, nil)", advanced, err)
	}
	assertFormerTenureState(t, localPath, false, false, false)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	peerInsert(t, peer, "b2")
	simulateCrash(t, peer)
	lock.expire() // the next acquire takes generation 2

	restoreN := installRestoreCounter(t)
	db := openNodeWriter(t, localPath, replicaDir, Config{})
	if g := db.Generation(); g != 2 {
		t.Fatalf("test setup: the former leader took generation %d, want 2", g)
	}
	assertWriterEntry(t, db, restoreN.Load(), 1)
	if got := strings.Join(itemNames(t, db), ","); got != "a1,b1,b2" {
		t.Fatalf("after the restore the writer reads %s, want a1,b1,b2", got)
	}
	finishNode(t, db, replicaDir, "a1", "b1", "b2")
}

func TestFailedCopyKeepsFormerTenureState(t *testing.T) {
	// A crashed former leader reopens as a follower. A refresh whose copy fails must
	// leave its tenure sidecar and litestream state untouched.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	a := openFormerLeader(t, localPath, replicaDir, "a1")
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, `INSERT INTO items (name) VALUES ('a2')`); err != nil { // the unshipped tail
		t.Fatal(err)
	}
	simulateCrash(t, a)
	lock.expire()
	peer := openPeerWriter(t, replicaDir, "b1")
	defer peer.Close()

	f, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
		Owner: "node", LeaseTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if f.IsLeader() {
		t.Fatal("the reopen must be a follower while the peer holds the lease")
	}
	assertFormerTenureState(t, localPath, true, false, true)
	before, led := readTenure(localPath + ".leasegen")
	if before == "" || !led {
		t.Fatalf("test setup: the tenure sidecar reads (%q, %v), want a lock owner", before, led)
	}

	fail := installCopyFailSwitch(t)
	fail.Store(true)
	peerInsert(t, peer, "b2")
	if _, err := f.Refresh(ctx); err == nil || !strings.Contains(err.Error(), "copy follow file") {
		t.Fatalf("Refresh error = %v, want a failed copy", err)
	}
	assertFormerTenureState(t, localPath, true, false, true)
	if after, led := readTenure(localPath + ".leasegen"); after != before || !led {
		t.Fatalf("the tenure sidecar reads (%q, %v) after a failed copy, want (%q, true)", after, led, before)
	}
}

// --- The lock owner of each acquire (#9) -------------------------------------------------

// isTenureID reports whether id is 16 bytes in hex.
func isTenureID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return false
		}
	}
	return true
}

// assertLockOwner checks that owner is base, "#" and a tenure id.
func assertLockOwner(t *testing.T, owner, base string) {
	t.Helper()
	id, ok := strings.CutPrefix(owner, base+"#")
	if !ok || !isTenureID(id) {
		t.Fatalf("lock owner %q is not %q, # and a tenure id", owner, base)
	}
}

func TestLockOwnerChangesAtEachAcquire(t *testing.T) {
	// Each acquire writes a lock owner that no other acquire writes. The owner starts
	// with Config.Owner, or with the default base when Config.Owner is empty.
	ctx := context.Background()
	for _, tc := range []struct {
		name, owner, base string
	}{
		{"explicit owner", "node", "node"},
		{"empty owner", "", defaultOwnerBase()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newMemS3()
			l := newMemTenureLeaser(tc.owner, client)
			l.TTL = -time.Second // each lease has expired by the next acquire
			var owners []string
			for i := 0; i < 2; i++ {
				lease, err := l.AcquireLease(ctx)
				if err != nil {
					t.Fatalf("acquire %d: %v", i+1, err)
				}
				owner := client.lockOwner(t, memLockKey)
				assertLockOwner(t, owner, tc.base)
				if lease.Owner != owner {
					t.Fatalf("acquire %d: the lease reports owner %q, the lock holds %q", i+1, lease.Owner, owner)
				}
				owners = append(owners, owner)
			}
			if owners[0] == owners[1] {
				t.Fatalf("two acquires wrote the same lock owner %q", owners[0])
			}
		})
	}
}

func TestRenewKeepsLockOwner(t *testing.T) {
	// A renewal writes the lock owner of its acquire again.
	ctx := context.Background()
	client := newMemS3()
	l := newMemTenureLeaser("node", client)
	l.TTL = time.Minute
	lease, err := l.AcquireLease(ctx)
	if err != nil {
		t.Fatal(err)
	}
	acquired := client.lockOwner(t, memLockKey)
	for i := 0; i < 2; i++ {
		if lease, err = l.RenewLease(ctx, lease); err != nil {
			t.Fatalf("renew %d: %v", i+1, err)
		}
		if got := client.lockOwner(t, memLockKey); got != acquired || lease.Owner != acquired {
			t.Fatalf("renew %d: lock owner %q, lease owner %q, want the owner of the acquire %q", i+1, got, lease.Owner, acquired)
		}
	}
}

// installMemLeaser points newLeaserFunc at the leaser of newLeaser over client.
func installMemLeaser(t *testing.T, client *memS3) {
	t.Helper()
	prev := newLeaserFunc
	newLeaserFunc = func(_ context.Context, _ S3Config, _ string, ttl time.Duration, owner string, _ *slog.Logger) (litestream.Leaser, error) {
		l := newMemTenureLeaser(owner, client)
		l.TTL = ttl
		return l, nil
	}
	t.Cleanup(func() { newLeaserFunc = prev })
}

func TestLockOwnerOfEncryptedInstanceIsOpaque(t *testing.T) {
	// With a key and an empty Config.Owner, the lock owner is the opaque id of Open and a
	// tenure id, and holds no hostname. Without a key, it starts with the default base.
	ctx := context.Background()
	hostname, _ := os.Hostname()
	for _, tc := range []struct {
		name   string
		key    []byte
		opaque bool
	}{
		{"encrypted", testKey(0xd1), true},
		{"unencrypted", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newMemS3()
			installMemLeaser(t, client)
			db, err := Open(ctx, Config{
				LocalPath: filepath.Join(t.TempDir(), "db.sqlite3"), BackupTo: "file://" + t.TempDir(),
				Role: RoleWriter, LeaseTTL: time.Minute, EncryptionKey: tc.key, Migrations: []string{itemsSchema},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			owner := client.lockOwner(t, memLockKey)
			if !tc.opaque {
				assertLockOwner(t, owner, defaultOwnerBase())
				return
			}
			if hostname != "" && strings.Contains(owner, hostname) {
				t.Fatalf("lock owner %q holds the hostname", owner)
			}
			if !isTenureID(db.cfg.Owner) {
				t.Fatalf("the base %q is not an opaque id", db.cfg.Owner)
			}
			assertLockOwner(t, owner, db.cfg.Owner)
		})
	}
}

func TestFakeLeaserReportsReplacedOwner(t *testing.T) {
	// The fake leaser reports the replaced owner as tenureLeaser does: the owner of the
	// lock that its last successful acquire replaced, and none when the acquire created
	// the lock.
	ctx := context.Background()
	lock := &fakeLock{}
	a := &fakeLeaser{lock: lock, base: "a", ttl: time.Minute}
	b := &fakeLeaser{lock: lock, base: "b", ttl: time.Minute}
	assertReplaced := func(t *testing.T, l *fakeLeaser, wantOwner string, wantExisted bool) {
		t.Helper()
		if owner, existed := l.replacedOwner(); owner != wantOwner || existed != wantExisted {
			t.Fatalf("replacedOwner = (%q, %v), want (%q, %v)", owner, existed, wantOwner, wantExisted)
		}
	}

	first, err := a.AcquireLease(ctx) // creates the lock
	if err != nil {
		t.Fatal(err)
	}
	assertReplaced(t, a, "", false)

	if _, err := b.AcquireLease(ctx); err == nil {
		t.Fatal("test setup: b must not acquire a held lock")
	}
	lock.expire()
	second, err := b.AcquireLease(ctx) // replaces the expired lock of a
	if err != nil {
		t.Fatal(err)
	}
	assertReplaced(t, b, first.Owner, true)

	if err := b.ReleaseLease(ctx, second); err != nil {
		t.Fatal(err)
	}
	if _, err := a.AcquireLease(ctx); err != nil { // creates the lock again
		t.Fatal(err)
	}
	assertReplaced(t, a, "", false)

	lock.steal("thief", time.Minute)
	lock.expire()
	if _, err := b.AcquireLease(ctx); err != nil {
		t.Fatal(err)
	}
	assertReplaced(t, b, "thief", true)
}

// --- The tenure proof of a returning writer (#9) -----------------------------------------

// enterAsWriter brings the instance "node" over localPath into the writer role, and
// returns it with the count of restores of that entry. Entry "open" takes the lease at
// Open. Entry "promote" opens a follower while the lock is held, then promotes it. A
// free lock is first taken by "holder", who writes nothing.
func enterAsWriter(t *testing.T, entry string, lock *fakeLock, localPath, replicaDir string) (*DB, int64) {
	t.Helper()
	ctx := context.Background()
	switch entry {
	case "open":
		lock.expire()
		restoreN := installRestoreCounter(t)
		db := openNodeWriter(t, localPath, replicaDir, Config{})
		return db, restoreN.Load()
	case "promote":
		lock.mu.Lock()
		free := lock.lease == nil
		lock.mu.Unlock()
		if free {
			lock.steal("holder", time.Minute)
		} else {
			lock.hold(time.Minute)
		}
		f, err := Open(ctx, Config{
			LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
			Owner: "node", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
		})
		if err != nil {
			t.Fatal(err)
		}
		if f.IsLeader() {
			t.Fatal("the instance must open as a follower while the lock is held")
		}
		lock.expire()
		restoreN := installRestoreCounter(t)
		promoted, err := f.tryPromoteOnce(ctx)
		if err != nil || !promoted {
			t.Fatalf("promote = (%v, %v), want (true, nil)", promoted, err)
		}
		return f, restoreN.Load()
	default:
		t.Fatalf("unknown entry %q", entry)
		return nil, 0
	}
}

// runCleanReleaseBetweenTenures is the first sequence of the fault. A crashes at
// generation 1. B acquires generation 2, writes and closes cleanly, so the lock is
// deleted. C acquires generation 1, writes, syncs and crashes. A then acquires
// generation 2, one above its own, and must restore the rows of B and C.
func runCleanReleaseBetweenTenures(t *testing.T, entry string) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	a := openFormerLeader(t, localPath, replicaDir, "a1")
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, `INSERT INTO items (name) VALUES ('a2')`); err != nil { // the unshipped tail
		t.Fatal(err)
	}
	simulateCrash(t, a)

	lock.expire()
	b := openPeerWriter(t, replicaDir, "b1")
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	c := openPeerWriter(t, replicaDir, "c1")
	if g := c.Generation(); g != 1 {
		t.Fatalf("test setup: C took generation %d, want 1", g)
	}
	simulateCrash(t, c)

	db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
	if g := db.Generation(); g != 2 {
		t.Fatalf("test setup: A took generation %d, want 2", g)
	}
	assertWriterEntry(t, db, restores, 1)
	if got := strings.Join(itemNames(t, db), ","); got != "a1,b1,c1" {
		t.Fatalf("after the entry the writer reads %s, want a1,b1,c1", got)
	}
	finishNode(t, db, replicaDir, "a1", "b1", "c1")
}

func TestOpenDirectCleanReleaseBetweenTenuresRestores(t *testing.T) {
	runCleanReleaseBetweenTenures(t, "open")
}

func TestPromoteCleanReleaseBetweenTenuresRestores(t *testing.T) {
	runCleanReleaseBetweenTenures(t, "promote")
}

// runPeerCrashAfterCleanClose is the second sequence of the fault. A closes cleanly,
// so the lock is deleted. B acquires generation 1, writes, syncs and crashes. A then
// acquires generation 2, one above its own, and must restore the rows of B, although
// it holds a clean marker.
func runPeerCrashAfterCleanClose(t *testing.T, entry string) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil {
		t.Fatal(err)
	}
	b := openPeerWriter(t, replicaDir, "b1")
	if g := b.Generation(); g != 1 {
		t.Fatalf("test setup: B took generation %d, want 1", g)
	}
	simulateCrash(t, b)

	db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
	if g := db.Generation(); g != 2 {
		t.Fatalf("test setup: A took generation %d, want 2", g)
	}
	assertWriterEntry(t, db, restores, 1)
	if got := strings.Join(itemNames(t, db), ","); got != "a1,b1" {
		t.Fatalf("after the entry the writer reads %s, want a1,b1", got)
	}
	finishNode(t, db, replicaDir, "a1", "b1")
}

func TestOpenDirectPeerCrashAfterCleanCloseRestores(t *testing.T) {
	runPeerCrashAfterCleanClose(t, "open")
}

func TestPromotePeerCrashAfterCleanCloseRestores(t *testing.T) {
	runPeerCrashAfterCleanClose(t, "promote")
}

// writeLegacySidecar replaces the tenure sidecar beside localPath with the number that
// an older build wrote.
func writeLegacySidecar(t *testing.T, localPath, gen string) {
	t.Helper()
	if err := os.WriteFile(localPath+".leasegen", []byte(gen+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// crashFormerLeader leads localPath as "node", ships a1, leaves the unshipped tail a2,
// and crashes. The lock stays held.
func crashFormerLeader(t *testing.T, localPath, replicaDir string) {
	t.Helper()
	ctx := context.Background()
	a := openFormerLeader(t, localPath, replicaDir, "a1")
	if err := a.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, `INSERT INTO items (name) VALUES ('a2')`); err != nil {
		t.Fatal(err)
	}
	simulateCrash(t, a)
}

func TestLegacyTenureSidecarNeverProves(t *testing.T) {
	// A sidecar of an older build holds a number. It never proves a tenure, even when the
	// replaced owner equals that number. The clean marker proof still runs, and the file
	// still marks a former leader.
	for _, entry := range []string{"open", "promote"} {
		t.Run(entry+": replica advanced restores", func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			replicaDir := "file://" + t.TempDir()
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil {
				t.Fatal(err)
			}
			writeLegacySidecar(t, localPath, "1")
			writeAsPeer(t, replicaDir, "p1")
			db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
			assertWriterEntry(t, db, restores, 1)
			finishNode(t, db, replicaDir, "a1", "p1")
		})
		t.Run(entry+": replica unchanged resumes by the clean marker", func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			replicaDir := "file://" + t.TempDir()
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil {
				t.Fatal(err)
			}
			writeLegacySidecar(t, localPath, "1")
			db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
			assertWriterEntry(t, db, restores, 0)
			finishNode(t, db, replicaDir, "a1")
		})
		t.Run(entry+": replaced owner equal to the number restores", func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			replicaDir := "file://" + t.TempDir()
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			crashFormerLeader(t, localPath, replicaDir)
			writeLegacySidecar(t, localPath, "1")
			lock.steal("1", time.Minute) // an older build whose Config.Owner is "1"
			db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
			if owner, existed := db.leaser.(replacedOwnerReporter).replacedOwner(); owner != "1" || !existed {
				t.Fatalf("test setup: replaced owner (%q, %v), want (\"1\", true)", owner, existed)
			}
			assertWriterEntry(t, db, restores, 1)
			finishNode(t, db, replicaDir, "a1")
		})
	}
	t.Run("a follower is a former leader", func(t *testing.T) {
		lock := &fakeLock{}
		installFakeLeaser(t, lock)
		ctx := context.Background()
		replicaDir := "file://" + t.TempDir()
		localPath := filepath.Join(t.TempDir(), "node.sqlite3")
		crashFormerLeader(t, localPath, replicaDir)
		writeLegacySidecar(t, localPath, "1")
		f, err := Open(ctx, Config{
			LocalPath: localPath, BackupTo: replicaDir, Role: RoleAuto,
			Owner: "node", LeaseTTL: time.Minute, OnDemandPromotion: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if f.IsLeader() {
			t.Fatal("the reopen must be a follower while the stale lease is held")
		}
		f.mu.Lock()
		eager := f.eager
		f.mu.Unlock()
		if !eager {
			t.Fatal("a crashed former leader with a legacy sidecar must stay eager")
		}
		if advanced, err := f.Refresh(ctx); err != nil || advanced {
			t.Fatalf("first Refresh = (%v, %v), want (false, nil): the seed must keep the unshipped tail", advanced, err)
		}
		if n := countItems(t, f); n != 2 {
			t.Fatalf("the follower serves %d rows, want 2 with the unshipped tail", n)
		}
	})
}

// plainLeaser hides the report of the leaser that it wraps.
type plainLeaser struct{ litestream.Leaser }

func TestLeaserWithoutReportRestores(t *testing.T) {
	// A leaser that does not report the replaced owner never proves a tenure, so even a
	// crashed writer with no other acquire since restores.
	for _, entry := range []string{"open", "promote"} {
		t.Run(entry, func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			prev := newLeaserFunc
			newLeaserFunc = func(ctx context.Context, s3 S3Config, backupTo string, ttl time.Duration, owner string, logger *slog.Logger) (litestream.Leaser, error) {
				l, err := prev(ctx, s3, backupTo, ttl, owner, logger)
				if err != nil {
					return nil, err
				}
				return plainLeaser{l}, nil
			}
			t.Cleanup(func() { newLeaserFunc = prev })
			replicaDir := "file://" + t.TempDir()
			localPath := filepath.Join(t.TempDir(), "node.sqlite3")
			crashFormerLeader(t, localPath, replicaDir)

			db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
			if _, ok := db.leaser.(replacedOwnerReporter); ok {
				t.Fatal("test setup: the leaser must not report")
			}
			assertWriterEntry(t, db, restores, 1)
			finishNode(t, db, replicaDir, "a1")
		})
	}
}

// assertTenureRecorded checks that the tenure sidecar of db holds the lock owner of its
// lease, and returns that owner.
func assertTenureRecorded(t *testing.T, db *DB) string {
	t.Helper()
	db.mu.Lock()
	owner := db.lease.Owner
	db.mu.Unlock()
	data, err := os.ReadFile(db.leaseGenPath())
	if err != nil {
		t.Fatal(err)
	}
	if want := "tenure " + owner + "\n"; string(data) != want {
		t.Fatalf("tenure sidecar holds %q, want %q", data, want)
	}
	if got, led := readTenure(db.leaseGenPath()); got != owner || !led {
		t.Fatalf("readTenure = (%q, %v), want (%q, true)", got, led, owner)
	}
	return owner
}

// syncDirOrSimulate syncs dir, and reports success where the platform cannot sync a
// directory. A test that checks a recorded tenure after a restore uses it, so the test
// runs on every platform.
func syncDirOrSimulate(dir string) error {
	if err := syncDir(dir); !errors.Is(err, errDirSyncUnsupported) {
		return err
	}
	return nil
}

func TestWriterEntryRecordsLockOwner(t *testing.T) {
	// Each writer entry records the lock owner of its lease in the tenure sidecar: a first
	// writer, a resume and a restore at Open, and a resume and a restore at a promotion.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	prevSync := syncDirFunc
	syncDirFunc = syncDirOrSimulate
	t.Cleanup(func() { syncDirFunc = prevSync })
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	first := openFormerLeader(t, localPath, replicaDir, "a1")
	owners := []string{assertTenureRecorded(t, first)}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		entry    string
		peer     bool // a peer writes before the entry, so the entry restores
		restores int64
	}{
		{"open", false, 0},
		{"open", true, 1},
		{"promote", false, 0},
		{"promote", true, 1},
	} {
		if step.peer {
			writeAsPeer(t, replicaDir, "p")
		}
		db, restores := enterAsWriter(t, step.entry, lock, localPath, replicaDir)
		assertWriterEntry(t, db, restores, step.restores)
		owners = append(owners, assertTenureRecorded(t, db))
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for _, o := range owners {
		if seen[o] {
			t.Fatalf("two writer entries recorded the same lock owner %q", o)
		}
		seen[o] = true
	}
}

// runAcquireWithoutLeading is the sequence that needs a tenure id for each acquire. A
// yields. B acquires, writes, syncs and crashes. A acquires, and both its restore and
// its release fail, so the lock holds a lock owner of A under which A led no file. The
// next acquire of A replaces that lock and must restore.
func runAcquireWithoutLeading(t *testing.T, entry string) {
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	a, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter, Owner: "node",
		LeaseTTL: time.Minute, OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.ExecContext(ctx, `INSERT INTO items (name) VALUES ('a1')`); err != nil {
		t.Fatal(err)
	}
	if err := a.YieldLease(ctx); err != nil {
		t.Fatal(err)
	}
	b := openPeerWriter(t, replicaDir, "b1")
	simulateCrash(t, b)

	lock.expire()
	restoreFails := installRestoreFailSwitch(t)
	restoreFails.Store(true)
	a.leaser.(*fakeLeaser).releaseFails.Store(true)
	if ok, err := a.TryPromote(ctx); ok || err == nil {
		t.Fatalf("test setup: TryPromote = (%v, %v), want a failed restore", ok, err)
	}
	restoreFails.Store(false)
	a.leaser.(*fakeLeaser).releaseFails.Store(false)
	lock.mu.Lock()
	held := lock.lease.Owner
	lock.mu.Unlock()
	if recorded, _ := readTenure(localPath + ".leasegen"); !strings.HasPrefix(held, "node#") || held == recorded {
		t.Fatalf("test setup: the lock holds %q and the sidecar %q, want a lock owner of node that the sidecar does not hold", held, recorded)
	}

	var db *DB
	var restores int64
	switch entry {
	case "promote":
		lock.expire()
		restoreN := installRestoreCounter(t)
		if ok, err := a.TryPromote(ctx); !ok || err != nil {
			t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
		}
		db, restores = a, restoreN.Load()
	case "open":
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		db, restores = enterAsWriter(t, "open", lock, localPath, replicaDir)
	}
	if owner, existed := db.leaser.(replacedOwnerReporter).replacedOwner(); owner != held || !existed {
		t.Fatalf("test setup: replaced owner (%q, %v), want (%q, true)", owner, existed, held)
	}
	assertWriterEntry(t, db, restores, 1)
	if got := strings.Join(itemNames(t, db), ","); got != "a1,b1" {
		t.Fatalf("after the entry the writer reads %s, want a1,b1", got)
	}
	finishNode(t, db, replicaDir, "a1", "b1")
}

func TestOpenDirectAcquireWithoutLeadingRestores(t *testing.T) {
	runAcquireWithoutLeading(t, "open")
}

func TestPromoteAcquireWithoutLeadingRestores(t *testing.T) {
	runAcquireWithoutLeading(t, "promote")
}

// dirSyncHook counts the directory syncs of a writer entry, and records whether the
// tenure sidecar beside localPath already held the lock owner of lock at a sync.
type dirSyncHook struct {
	syncs          atomic.Int64
	recordedAtSync atomic.Bool
	err            atomic.Value // a syncResult; its nil error runs syncDirOrSimulate
}

// syncResult is the error that a dirSyncHook returns.
type syncResult struct{ err error }

// installDirSyncHook routes syncDirFunc through a new dirSyncHook.
func installDirSyncHook(t *testing.T, lock *fakeLock, localPath string) *dirSyncHook {
	t.Helper()
	h := &dirSyncHook{}
	prev := syncDirFunc
	syncDirFunc = func(dir string) error {
		h.syncs.Add(1)
		lock.mu.Lock()
		owner := lock.lease.Owner
		lock.mu.Unlock()
		if got, _ := readTenure(localPath + ".leasegen"); got == owner {
			h.recordedAtSync.Store(true)
		}
		if r, _ := h.err.Load().(syncResult); r.err != nil {
			return r.err
		}
		return syncDirOrSimulate(dir)
	}
	t.Cleanup(func() { syncDirFunc = prev })
	return h
}

func TestRestoredEntryWithoutDirSyncRecordsNoTenure(t *testing.T) {
	// Every writer entry syncs the directory before it records its tenure, so a power
	// loss cannot keep the new sidecar beside an old file. When the sync fails, the entry
	// removes the sidecar and records none. Where a directory sync is not supported, an
	// entry that resumed records its tenure, and an entry that restored records none.
	for _, entry := range []string{"open", "promote"} {
		for _, restored := range []bool{true, false} {
			for _, tc := range []struct {
				name    string
				syncErr error
			}{
				{"sync succeeds", nil},
				{"sync fails", errors.New("dir sync boom")},
				{"sync unsupported", errDirSyncUnsupported},
			} {
				kind := "resumed"
				if restored {
					kind = "restored"
				}
				t.Run(entry+": "+kind+": "+tc.name, func(t *testing.T) {
					lock := &fakeLock{}
					installFakeLeaser(t, lock)
					replicaDir := "file://" + t.TempDir()
					localPath := filepath.Join(t.TempDir(), "node.sqlite3")
					// The setup syncs, so it records a tenure on every platform.
					hook := installDirSyncHook(t, lock, localPath)
					if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil {
						t.Fatal(err)
					}
					var wantRestores int64
					if restored {
						writeAsPeer(t, replicaDir, "p1") // the next entry restores
						wantRestores = 1
					}
					hook.syncs.Store(0)
					hook.recordedAtSync.Store(false)
					hook.err.Store(syncResult{tc.syncErr})

					db, restores := enterAsWriter(t, entry, lock, localPath, replicaDir)
					defer db.Close()
					assertWriterEntry(t, db, restores, wantRestores)
					if hook.syncs.Load() == 0 {
						t.Fatal("the entry did not sync the directory")
					}
					if hook.recordedAtSync.Load() {
						t.Fatal("the entry recorded its tenure before the directory sync")
					}
					if tc.syncErr == nil || (errors.Is(tc.syncErr, errDirSyncUnsupported) && !restored) {
						assertTenureRecorded(t, db)
						return
					}
					if _, err := os.Stat(localPath + ".leasegen"); !os.IsNotExist(err) {
						t.Fatalf("tenure sidecar after a failed sync: stat error %v, want not exist", err)
					}
				})
			}
		}
	}

	t.Run("restore with a failed sync, yield, promotion with a working sync", func(t *testing.T) {
		// The restore records no tenure, and the yield writes a clean marker. The promotion
		// resumes by that marker, and records its tenure only after a directory sync.
		lock := &fakeLock{}
		installFakeLeaser(t, lock)
		ctx := context.Background()
		replicaDir := "file://" + t.TempDir()
		localPath := filepath.Join(t.TempDir(), "node.sqlite3")
		if err := openFormerLeader(t, localPath, replicaDir, "a1").Close(); err != nil {
			t.Fatal(err)
		}
		writeAsPeer(t, replicaDir, "p1")
		hook := installDirSyncHook(t, lock, localPath)
		hook.err.Store(syncResult{errors.New("dir sync boom")})
		restoreN := installRestoreCounter(t)
		a, err := Open(ctx, Config{
			LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter, Owner: "node",
			LeaseTTL: time.Minute, OnDemandPromotion: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		assertWriterEntry(t, a, restoreN.Load(), 1)
		if _, err := os.Stat(localPath + ".leasegen"); !os.IsNotExist(err) {
			t.Fatalf("test setup: tenure sidecar after a failed sync: stat error %v, want not exist", err)
		}
		if err := a.YieldLease(ctx); err != nil {
			t.Fatal(err)
		}

		hook.err.Store(syncResult{})
		hook.syncs.Store(0)
		restoreN = installRestoreCounter(t)
		if ok, err := a.TryPromote(ctx); !ok || err != nil {
			t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
		}
		assertWriterEntry(t, a, restoreN.Load(), 0)
		if hook.syncs.Load() == 0 {
			t.Fatal("the promotion that resumed did not sync the directory")
		}
		if hook.recordedAtSync.Load() {
			t.Fatal("the promotion recorded its tenure before the directory sync")
		}
		assertTenureRecorded(t, a)
	})
}

// --- The clean marker under a live lease (#10) ------------------------------------------

// installLateProbe arms a one-shot replica probe. The next probe sleeps until the lease
// of ttl is past its safe renewal deadline, expires the lock, runs during (if set), and
// then returns the real probe. Later probes, and probes inside during, run the real one.
func installLateProbe(t *testing.T, lock *fakeLock, ttl time.Duration, during func()) *atomic.Bool {
	t.Helper()
	var armed atomic.Bool
	prev := replicaLatestTXIDFunc
	replicaLatestTXIDFunc = func(ctx context.Context, c litestream.ReplicaClient) (ltx.TXID, error) {
		if armed.CompareAndSwap(true, false) {
			time.Sleep(ttl)
			lock.expire()
			if during != nil {
				during()
			}
		}
		return prev(ctx, c)
	}
	t.Cleanup(func() { replicaLatestTXIDFunc = prev })
	return &armed
}

// openShortLeaseWriter opens the writer "w" over localPath with a lease of ttl.
func openShortLeaseWriter(t *testing.T, localPath, replicaDir string, ttl time.Duration, names ...string) *DB {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, Config{
		LocalPath: localPath, BackupTo: replicaDir, Role: RoleWriter, Owner: "w",
		LeaseTTL: ttl, OnDemandPromotion: true, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// assertNoCleanMarker checks that no clean marker is beside localPath.
func assertNoCleanMarker(t *testing.T, localPath string) {
	t.Helper()
	if _, ok := readCleanShutdown(localPath + ".cleanshutdown"); ok {
		t.Fatal("a probe that outlived the lease wrote a clean marker")
	}
}

func TestYieldLateProbeWritesNoCleanMarker(t *testing.T) {
	// The probe of the yield returns after the lease passed its safe renewal deadline, so
	// the yield writes no clean marker.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	const ttl = 900 * time.Millisecond
	localPath := filepath.Join(t.TempDir(), "w.sqlite3")
	db := openShortLeaseWriter(t, localPath, "file://"+t.TempDir(), ttl, "v1")
	defer db.Close()

	installLateProbe(t, lock, ttl, nil).Store(true)
	_ = db.YieldLease(context.Background()) // the release may fail; the marker is the point
	if db.IsLeader() {
		t.Fatal("the instance must not lead after the yield")
	}
	assertNoCleanMarker(t, localPath)
}

func TestCloseLateProbeWritesNoCleanMarker(t *testing.T) {
	// The probe of Close returns after the lease passed its safe renewal deadline, so
	// Close writes no clean marker.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	const ttl = 900 * time.Millisecond
	localPath := filepath.Join(t.TempDir(), "w.sqlite3")
	db := openShortLeaseWriter(t, localPath, "file://"+t.TempDir(), ttl, "v1")

	installLateProbe(t, lock, ttl, nil).Store(true)
	_ = db.Close() // the release may fail; the marker is the point
	assertNoCleanMarker(t, localPath)
}

func TestYieldLateProbeThenPeerWriteRestores(t *testing.T) {
	// The probe of the yield outlives the lease. A peer takes the expired lease, writes and
	// closes before the probe returns, so the probe sees the position of the peer. A marker
	// at that position would prove a file without the row of the peer. With no marker, the
	// next acquire of the instance restores.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	const ttl = 900 * time.Millisecond
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "w.sqlite3")
	db := openShortLeaseWriter(t, localPath, replicaDir, ttl, "v1")
	defer db.Close()

	var peerErr error
	peerDone := make(chan struct{})
	late := installLateProbe(t, lock, ttl, func() {
		defer close(peerDone)
		p, err := Open(ctx, Config{
			LocalPath: filepath.Join(t.TempDir(), "peer.sqlite3"), BackupTo: replicaDir,
			Role: RoleWriter, Owner: "peer", LeaseTTL: time.Minute, Migrations: []string{itemsSchema},
		})
		if err != nil {
			peerErr = err
			return
		}
		if _, peerErr = p.ExecContext(ctx, `INSERT INTO items (name) VALUES ('peer')`); peerErr == nil {
			peerErr = p.Close()
		}
	})
	late.Store(true)
	_ = db.YieldLease(ctx)
	<-peerDone
	if peerErr != nil {
		t.Fatalf("peer write: %v", peerErr)
	}
	assertNoCleanMarker(t, localPath)

	restoreN := installRestoreCounter(t)
	if ok, err := db.TryPromote(ctx); !ok || err != nil {
		t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
	}
	if n := restoreN.Load(); n != 1 {
		t.Fatalf("restoreDBFunc was called %d times, want 1", n)
	}
	if got := strings.Join(itemNames(t, db), ","); got != "v1,peer" {
		t.Fatalf("after the promotion the writer reads %s, want v1,peer", got)
	}
}

// newKeeperDB returns a DB whose fake leaser holds a fresh lease of ttl, for the tests of
// a keeper alone. A keeper reads only the leaser, the TTL and the logger of its DB, so
// the test needs no Open.
func newKeeperDB(t *testing.T, ttl time.Duration) (*DB, *fakeLeaser, *fakeLock, *litestream.Lease) {
	t.Helper()
	lock := &fakeLock{}
	fl := &fakeLeaser{lock: lock, base: "keeper", ttl: ttl}
	lease, err := fl.AcquireLease(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{leaser: fl, leaseTTL: ttl, logger: slog.New(slog.DiscardHandler)}
	return db, fl, lock, lease
}

// lockETag returns the ETag of the lease that lock holds, or "" when it holds none.
func lockETag(lock *fakeLock) string {
	lock.mu.Lock()
	defer lock.mu.Unlock()
	if lock.lease == nil {
		return ""
	}
	return lock.lease.ETag
}

func TestLeaseKeeperRenewsAtStart(t *testing.T) {
	// The first renewal runs at the start of the keeper, not one interval later: the
	// acquire itself can be slow, and its lease is stamped before the request leaves.
	ttl := 3 * time.Second // the first interval is 1s, far beyond the wait below
	db, fl, lock, lease := newKeeperDB(t, ttl)

	k := db.startLeaseKeeper(context.Background(), lease)
	defer k.stop()
	waitFor(t, 500*time.Millisecond, func() bool { return fl.renewN.Load() >= 1 }, "the keeper to renew at its start")
	waitFor(t, 500*time.Millisecond, func() bool { return k.lease().ETag != lease.ETag }, "the keeper to hold the renewed lease")
	if got, want := k.lease().ETag, lockETag(lock); got != want {
		t.Fatalf("the keeper holds the lease with ETag %s, the lock has %s", got, want)
	}
	if !k.live() {
		t.Fatalf("the keeper is not live after a successful renewal: %v", k.cause())
	}
}

func TestLeaseKeeperRenews(t *testing.T) {
	// A keeper renews every third of LeaseTTL, so its lease outlives the lease of the
	// acquire, and the keeper stays live.
	ttl := 300 * time.Millisecond
	db, fl, lock, lease := newKeeperDB(t, ttl)

	k := db.startLeaseKeeper(context.Background(), lease)
	defer k.stop()
	time.Sleep(2 * ttl)

	if !k.live() {
		t.Fatalf("the keeper is not live after two TTLs: %v", k.cause())
	}
	if n := fl.renewN.Load(); n < 4 {
		t.Fatalf("the keeper renewed %d times in two TTLs, want at least 4", n)
	}
	if !lease.ExpiresAt.Before(time.Now()) {
		t.Fatal("the lease of the acquire has not expired yet; the test proves nothing")
	}
	lock.mu.Lock()
	expired := lock.lease == nil || lock.lease.IsExpired()
	lock.mu.Unlock()
	if expired {
		t.Fatal("the lock expired while the keeper ran")
	}
	// Stop first: a renewal between the two reads would change the lock.
	if got, want := k.stop().ETag, lockETag(lock); got != want {
		t.Fatalf("the keeper holds the lease with ETag %s, the lock has %s", got, want)
	}
}

func TestLeaseKeeperStopsWhenLockIsReplaced(t *testing.T) {
	// A renewal that fails because a peer replaced the lock cancels the context of the
	// keeper, and the cause wraps ErrLeaseNotHeld.
	ttl := 300 * time.Millisecond
	db, fl, lock, lease := newKeeperDB(t, ttl)

	k := db.startLeaseKeeper(context.Background(), lease)
	defer k.stop()
	waitFor(t, time.Second, func() bool { return fl.renewN.Load() >= 1 }, "the first renewal")
	lock.steal("thief", time.Minute)

	select {
	case <-k.ctx.Done():
	case <-time.After(2 * ttl):
		t.Fatal("the keeper did not cancel its context after the lock was replaced")
	}
	if k.live() {
		t.Fatal("a keeper whose renewal failed reports live")
	}
	if err := k.cause(); !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("cause = %v, want an error that wraps ErrLeaseNotHeld", err)
	}
}

func TestLeaseKeeperStopsWhenRenewBlocks(t *testing.T) {
	// A renewal that blocks stops the keeper before its lease expires: the renewal is
	// bounded by the safe renewal deadline of the lease that the keeper holds.
	ttl := 600 * time.Millisecond
	db, fl, _, lease := newKeeperDB(t, ttl)
	fl.renewBlocks.Store(true)

	k := db.startLeaseKeeper(context.Background(), lease)
	defer k.stop()

	select {
	case <-k.ctx.Done():
		if now := time.Now(); !now.Before(lease.ExpiresAt) {
			t.Fatalf("the keeper stopped at %v, not before the lease expired at %v", now, lease.ExpiresAt)
		}
	case <-time.After(ttl + time.Second):
		t.Fatal("the keeper never stopped while its renewal blocked")
	}
	if k.live() {
		t.Fatal("a keeper whose renewal blocked reports live")
	}
	if err := k.cause(); !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("cause = %v, want an error that wraps ErrLeaseNotHeld", err)
	}
	if got := k.stop(); got.ETag != lease.ETag {
		t.Fatalf("stop returned the lease with ETag %s, want the lease of the acquire %s", got.ETag, lease.ETag)
	}
}

func TestLeaseKeeperStopReturnsNewestLease(t *testing.T) {
	// stop ends the renewals and returns the newest lease, which still holds the lock:
	// a release with it frees the lock.
	ttl := 300 * time.Millisecond
	db, fl, lock, lease := newKeeperDB(t, ttl)

	k := db.startLeaseKeeper(context.Background(), lease)
	waitFor(t, 2*time.Second, func() bool { return fl.renewN.Load() >= 3 }, "three renewals")
	newest := k.stop()

	if newest.ETag == lease.ETag {
		t.Fatal("stop returned the lease of the acquire after three renewals")
	}
	if want := lockETag(lock); newest.ETag != want {
		t.Fatalf("stop returned the lease with ETag %s, the lock has %s", newest.ETag, want)
	}
	n := fl.renewN.Load()
	time.Sleep(ttl)
	if got := fl.renewN.Load(); got != n {
		t.Fatalf("the keeper renewed %d times after stop", got-n)
	}
	if err := fl.ReleaseLease(context.Background(), newest); err != nil {
		t.Fatalf("release with the newest lease: %v", err)
	}
	if etag := lockETag(lock); etag != "" {
		t.Fatalf("the lock is still held with ETag %s after the release", etag)
	}
}

func TestLeaseKeeperLeavesNoGoroutine(t *testing.T) {
	// A keeper leaves no goroutine behind, whether it is stopped while live or after a
	// renewal failed.
	for _, tc := range []struct {
		name string
		fail func(*fakeLeaser, *fakeLock)
	}{
		{"live", nil},
		{"lock replaced", func(_ *fakeLeaser, lock *fakeLock) { lock.steal("thief", time.Minute) }},
		{"renewal blocks", func(fl *fakeLeaser, _ *fakeLock) { fl.renewBlocks.Store(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ttl := 300 * time.Millisecond
			db, fl, lock, lease := newKeeperDB(t, ttl)
			runtime.GC()
			baseline := runtime.NumGoroutine()

			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			k := db.startLeaseKeeper(parent, lease)
			waitFor(t, time.Second, func() bool { return fl.renewN.Load() >= 1 }, "the first renewal")
			if tc.fail != nil {
				tc.fail(fl, lock)
				select {
				case <-k.ctx.Done():
				case <-time.After(2 * time.Second):
					t.Fatal("the keeper did not stop after its renewal failed")
				}
			}
			k.stop()
			cancel()
			waitFor(t, 2*time.Second, func() bool {
				runtime.GC()
				return runtime.NumGoroutine() <= baseline
			}, fmt.Sprintf("goroutines to return to the baseline %d", baseline))
		})
	}
}

// The tests below pin the writer entry under a keeper (INVARIANTS.md #2): a slow step
// keeps the lease, a lost lease stops the entry, and the entry ends through the keeper.

// entryTTL is the LeaseTTL of the tests of a writer entry. A slow step stalls for three
// of it, and a keeper renews every third of it.
const entryTTL = 600 * time.Millisecond

// hookMigration is a migration that runs the function of installMigrationHook.
const hookMigration = `SELECT s3lite_test_hook()`

var (
	migrationHook    atomic.Pointer[func()]
	registerHookOnce sync.Once
)

// installMigrationHook makes hookMigration run fn, on the goroutine of the writer entry.
// Install it before the instance opens connections: SQLite knows the function only on
// connections that open after its registration.
func installMigrationHook(t *testing.T, fn func()) {
	t.Helper()
	registerHookOnce.Do(func() {
		sqlite.MustRegisterScalarFunction("s3lite_test_hook", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			if h := migrationHook.Load(); h != nil {
				(*h)()
			}
			return nil, nil
		})
	})
	migrationHook.Store(&fn)
	t.Cleanup(func() { migrationHook.Store(nil) })
}

// installRestoreHook makes each restore of restoreDBFunc run fn with its context first.
func installRestoreHook(t *testing.T, fn func(ctx context.Context)) {
	t.Helper()
	prev := restoreDBFunc
	restoreDBFunc = func(ctx context.Context, cfg replicaConfig, url, dest string, logger *slog.Logger, onProgress func(applied, total int64)) error {
		fn(ctx)
		return prev(ctx, cfg, url, dest, logger, onProgress)
	}
	t.Cleanup(func() { restoreDBFunc = prev })
}

// installSyncDirHook makes each directory sync before a tenure record run fn first.
func installSyncDirHook(t *testing.T, fn func()) {
	t.Helper()
	prev := syncDirFunc
	syncDirFunc = func(dir string) error {
		fn()
		return prev(dir)
	}
	t.Cleanup(func() { syncDirFunc = prev })
}

// storeRecorder records each litestream store that a writer entry opens.
type storeRecorder struct {
	mu     sync.Mutex
	stores []*litestream.Store
}

// installStoreRecorder routes openStoreFunc through a new storeRecorder. before, when it
// is set, runs with the context of the entry before each store opens.
func installStoreRecorder(t *testing.T, before func(ctx context.Context)) *storeRecorder {
	t.Helper()
	r := &storeRecorder{}
	prev := openStoreFunc
	openStoreFunc = func(ctx context.Context, store *litestream.Store) error {
		r.mu.Lock()
		r.stores = append(r.stores, store)
		r.mu.Unlock()
		if before != nil {
			before(ctx)
		}
		return prev(ctx, store)
	}
	t.Cleanup(func() { openStoreFunc = prev })
	return r
}

// running returns the number of recorded stores whose database still replicates.
func (r *storeRecorder) running() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.stores {
		for _, d := range s.DBs() {
			if d.IsOpen() {
				n++
			}
		}
	}
	return n
}

// installEntryLeaser is installFakeLeaser, and it also runs configure on each new leaser
// before its first use. It returns the newest leaser.
func installEntryLeaser(t *testing.T, lock *fakeLock, configure func(*fakeLeaser)) *atomic.Pointer[fakeLeaser] {
	t.Helper()
	var last atomic.Pointer[fakeLeaser]
	prev := newLeaserFunc
	newLeaserFunc = func(_ context.Context, _ S3Config, _ string, ttl time.Duration, owner string, _ *slog.Logger) (litestream.Leaser, error) {
		if owner == "" {
			owner = defaultOwnerBase()
		}
		f := &fakeLeaser{lock: lock, base: owner, ttl: ttl}
		if configure != nil {
			configure(f)
		}
		last.Store(f)
		return f, nil
	}
	t.Cleanup(func() { newLeaserFunc = prev })
	return &last
}

// stallAndProbe stalls a step of a writer entry for three entryTTL, or until ctx is
// done. Every quarter of entryTTL a peer tries to acquire lock, and won counts the
// acquires that succeed.
func stallAndProbe(ctx context.Context, lock *fakeLock, won *atomic.Int64) {
	peer := &fakeLeaser{lock: lock, base: "peer", ttl: entryTTL}
	end := time.Now().Add(3 * entryTTL)
	for time.Now().Before(end) {
		if sleepCtx(ctx, entryTTL/4) != nil {
			return
		}
		if _, err := peer.AcquireLease(context.Background()); err == nil {
			won.Add(1)
		}
	}
}

// lockOwner returns the owner of the lock, or "" when no lease holds it.
func lockOwner(lock *fakeLock) string {
	lock.mu.Lock()
	defer lock.mu.Unlock()
	if lock.lease == nil {
		return ""
	}
	return lock.lease.Owner
}

// openEntryWriter opens the instance "node" as a writer over localPath with entryTTL.
func openEntryWriter(localPath, replicaDir string, role Role, migrations ...string) (*DB, error) {
	return Open(context.Background(), Config{
		LocalPath:  localPath,
		BackupTo:   replicaDir,
		Role:       role,
		Owner:      "node",
		LeaseTTL:   entryTTL,
		Migrations: append([]string{itemsSchema}, migrations...),
	})
}

// openEntryFollower opens the instance "node" as a follower that promotes only through
// TryPromote, so a test decides when its writer entry runs.
func openEntryFollower(t *testing.T, replicaDir string, migrations ...string) *DB {
	t.Helper()
	db, err := Open(context.Background(), Config{
		LocalPath:         filepath.Join(t.TempDir(), "node.sqlite3"),
		BackupTo:          replicaDir,
		Role:              RoleFollower,
		Owner:             "node",
		LeaseTTL:          entryTTL,
		OnDemandPromotion: true,
		Migrations:        append([]string{itemsSchema}, migrations...),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// newFilledReplica returns a replica that holds the row "v1", with the lock free.
func newFilledReplica(t *testing.T) string {
	t.Helper()
	replicaDir := "file://" + t.TempDir()
	writeAsPeer(t, replicaDir, "v1")
	return replicaDir
}

// assertLeads checks that db leads, reads want, and writes.
func assertLeads(t *testing.T, db *DB, want string) {
	t.Helper()
	if !db.IsLeader() {
		t.Fatal("the instance does not lead after its writer entry")
	}
	if got := strings.Join(itemNames(t, db), ","); got != want {
		t.Fatalf("the writer reads %q, want %q", got, want)
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO items (name) VALUES ('node')`); err != nil {
		t.Fatalf("the writer cannot write: %v", err)
	}
}

func TestOpenDirectSlowRestoreKeepsLease(t *testing.T) {
	// A restore at Open that takes three LeaseTTL keeps the lease: a peer that tries to
	// acquire meanwhile gets LeaseExistsError, and Open leads afterwards.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	replicaDir := newFilledReplica(t)
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeUnprovenFile(t, localPath, "stale") // no proof, so the entry restores
	var won atomic.Int64
	installRestoreHook(t, func(ctx context.Context) { stallAndProbe(ctx, lock, &won) })

	db, err := openEntryWriter(localPath, replicaDir, RoleWriter)
	if err != nil {
		t.Fatalf("Open with a slow restore: %v", err)
	}
	defer db.Close()
	if n := won.Load(); n != 0 {
		t.Fatalf("a peer acquired the lease %d times during the restore", n)
	}
	assertLeads(t, db, "v1")
}

func TestPromoteSlowRestoreKeepsLease(t *testing.T) {
	// The same at a promotion: its rebuild takes three LeaseTTL and keeps the lease.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	db := openEntryFollower(t, newFilledReplica(t))
	var won atomic.Int64
	installRestoreHook(t, func(ctx context.Context) { stallAndProbe(ctx, lock, &won) })

	if ok, err := db.TryPromote(context.Background()); !ok || err != nil {
		t.Fatalf("TryPromote with a slow restore = (%v, %v), want (true, nil)", ok, err)
	}
	if n := won.Load(); n != 0 {
		t.Fatalf("a peer acquired the lease %d times during the restore", n)
	}
	assertLeads(t, db, "v1")
}

func TestOpenDirectSlowMigrationKeepsLease(t *testing.T) {
	// A migration at Open that takes three LeaseTTL keeps the lease.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	var won atomic.Int64
	installMigrationHook(t, func() { stallAndProbe(context.Background(), lock, &won) })

	db, err := openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), "file://"+t.TempDir(), RoleWriter, hookMigration)
	if err != nil {
		t.Fatalf("Open with a slow migration: %v", err)
	}
	defer db.Close()
	if n := won.Load(); n != 0 {
		t.Fatalf("a peer acquired the lease %d times during the migration", n)
	}
	assertLeads(t, db, "")
}

func TestPromoteSlowReplicationStartKeepsLease(t *testing.T) {
	// A start of replication at a promotion that takes three LeaseTTL keeps the lease.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	db := openEntryFollower(t, newFilledReplica(t))
	var won atomic.Int64
	installStoreRecorder(t, func(ctx context.Context) { stallAndProbe(ctx, lock, &won) })

	if ok, err := db.TryPromote(context.Background()); !ok || err != nil {
		t.Fatalf("TryPromote with a slow start of replication = (%v, %v), want (true, nil)", ok, err)
	}
	if n := won.Load(); n != 0 {
		t.Fatalf("a peer acquired the lease %d times during the start of replication", n)
	}
	assertLeads(t, db, "v1")
}

// entryPhase replaces the lock during one step of a writer entry.
type entryPhase struct {
	name string
	// install makes the step replace the lock with replace, and then stall.
	install func(t *testing.T, replace func()) *storeRecorder
}

// entryPhases are the four steps of a writer entry in which a peer replaces the lock.
// Each step stalls after the replacement for half of entryTTL, so the keeper sees it.
// The sidecar write blocks for a whole entryTTL, as a sync that hangs.
var entryPhases = []entryPhase{
	{"restore", func(t *testing.T, replace func()) *storeRecorder {
		installRestoreHook(t, func(ctx context.Context) { replace(); _ = sleepCtx(ctx, entryTTL/2) })
		return installStoreRecorder(t, nil)
	}},
	{"sidecar write", func(t *testing.T, replace func()) *storeRecorder {
		installSyncDirHook(t, func() { replace(); time.Sleep(entryTTL) })
		return installStoreRecorder(t, nil)
	}},
	{"replication start", func(t *testing.T, replace func()) *storeRecorder {
		return installStoreRecorder(t, func(ctx context.Context) { replace(); _ = sleepCtx(ctx, entryTTL/2) })
	}},
	{"migration", func(t *testing.T, replace func()) *storeRecorder {
		installMigrationHook(t, func() { replace(); time.Sleep(entryTTL / 2) })
		return installStoreRecorder(t, nil)
	}},
}

// replaceOnce returns a func that replaces lock for "thief" at its first call only.
func replaceOnce(lock *fakeLock) func() {
	var once sync.Once
	return func() { once.Do(func() { lock.steal("thief", time.Minute) }) }
}

func TestOpenDirectLockReplacedDuringEntryFails(t *testing.T) {
	// A peer replaces the lock during the writer entry of Open. Open fails in every role
	// with an error that wraps ErrLeaseNotHeld, no replication runs afterwards, and the
	// lock of the peer stays.
	for _, phase := range entryPhases {
		for _, role := range []Role{RoleWriter, RoleAuto} {
			t.Run(phase.name+"/"+role.String(), func(t *testing.T) {
				lock := &fakeLock{}
				installFakeLeaser(t, lock)
				replicaDir := newFilledReplica(t)
				localPath := filepath.Join(t.TempDir(), "node.sqlite3")
				writeUnprovenFile(t, localPath, "stale") // no proof, so the entry restores
				installMigrationHook(t, func() {})
				stores := phase.install(t, replaceOnce(lock))

				db, err := openEntryWriter(localPath, replicaDir, role, hookMigration)
				if err == nil {
					db.Close()
					t.Fatal("Open succeeded after a peer replaced the lock during its entry")
				}
				if !errors.Is(err, litestream.ErrLeaseNotHeld) {
					t.Fatalf("Open = %v, want an error that wraps ErrLeaseNotHeld", err)
				}
				if n := stores.running(); n != 0 {
					t.Fatalf("%d replication stores still run after the failed Open", n)
				}
				if owner := lockOwner(lock); !strings.HasPrefix(owner, "thief") {
					t.Fatalf("the lock belongs to %q after the failed Open, want the peer", owner)
				}
			})
		}
	}
}

func TestPromoteLockReplacedDuringEntryStaysFollower(t *testing.T) {
	// A peer replaces the lock during the writer entry of a promotion. The promotion
	// fails with an error that wraps ErrLeaseNotHeld, and the instance stays a read-only
	// follower that serves reads, with no replication.
	for _, phase := range entryPhases {
		t.Run(phase.name, func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			installMigrationHook(t, func() {}) // registered before the follower connects
			db := openEntryFollower(t, newFilledReplica(t), hookMigration)
			stores := phase.install(t, replaceOnce(lock))

			ok, err := db.TryPromote(context.Background())
			if ok || !errors.Is(err, litestream.ErrLeaseNotHeld) {
				t.Fatalf("TryPromote = (%v, %v), want false and an error that wraps ErrLeaseNotHeld", ok, err)
			}
			if db.IsLeader() {
				t.Fatal("IsLeader is true after the failed promotion")
			}
			if got := strings.Join(itemNames(t, db), ","); got != "v1" {
				t.Fatalf("the follower reads %q after the failed promotion, want v1", got)
			}
			if _, err := db.ExecContext(context.Background(), `INSERT INTO items (name) VALUES ('nope')`); err == nil {
				t.Fatal("the handle accepts writes after the failed promotion")
			}
			db.mu.Lock()
			running := db.store != nil
			db.mu.Unlock()
			if running || stores.running() != 0 {
				t.Fatal("replication still runs after the failed promotion")
			}
			if owner := lockOwner(lock); !strings.HasPrefix(owner, "thief") {
				t.Fatalf("the lock belongs to %q after the failed promotion, want the peer", owner)
			}
		})
	}
}

func TestOpenDirectBlockedRenewDuringRestoreFails(t *testing.T) {
	// A renewal that blocks during the restore of Open stops the entry before the lease
	// expires, and Open fails with an error that wraps ErrLeaseNotHeld.
	lock := &fakeLock{}
	leaser := installEntryLeaser(t, lock, nil)
	replicaDir := newFilledReplica(t)
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")
	writeUnprovenFile(t, localPath, "stale")
	var stoppedBeforeExpiry, stopped atomic.Bool
	installRestoreHook(t, func(ctx context.Context) {
		leaser.Load().renewBlocks.Store(true)
		if sleepCtx(ctx, 3*entryTTL) == nil {
			return // the entry did not stop
		}
		stopped.Store(true)
		lock.mu.Lock()
		expiresAt := lock.lease.ExpiresAt // the newest lease: no renewal succeeds after this
		lock.mu.Unlock()
		stoppedBeforeExpiry.Store(time.Now().Before(expiresAt))
	})

	db, err := openEntryWriter(localPath, replicaDir, RoleWriter)
	if err == nil {
		db.Close()
		t.Fatal("Open succeeded while every renewal blocked")
	}
	if !stopped.Load() {
		t.Fatal("the restore ran for three LeaseTTL: the blocked renewal did not stop the entry")
	}
	if !stoppedBeforeExpiry.Load() {
		t.Fatal("the entry stopped after its lease expired")
	}
	if !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("Open = %v, want an error that wraps ErrLeaseNotHeld", err)
	}
}

func TestEntryErrorAfterRenewReleasesLock(t *testing.T) {
	// An entry that fails after a renewal releases the newest lease, so the lock is gone.
	// A failed migration returns its own error. A handoff whose first renewal returns
	// late and whose second one fails releases the result of the first one.
	for _, tc := range []struct {
		name    string
		promote bool
		handoff bool
	}{
		{name: "open, migration fails"},
		{name: "promotion, migration fails", promote: true},
		{name: "open, second handoff renewal fails", handoff: true},
		{name: "promotion, second handoff renewal fails", promote: true, handoff: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lock := &fakeLock{}
			var armed atomic.Bool
			var afterArm atomic.Int64
			leaser := installEntryLeaser(t, lock, func(f *fakeLeaser) {
				f.renewHook = func(int64) (time.Duration, error) {
					if !armed.Load() {
						return 0, nil
					}
					switch afterArm.Add(1) {
					case 1:
						return entryTTL * 6 / 10, nil // a late response: renew again
					case 2:
						return 0, errors.New("renew boom")
					}
					return 0, nil
				}
			})
			migrations := []string{hookMigration}
			if !tc.handoff {
				migrations = append(migrations, `THIS IS NOT VALID SQL`)
			}
			installMigrationHook(t, func() {
				// The keeper renewed before the failure.
				waitFor(t, time.Second, func() bool { return leaser.Load().renewOK.Load() >= 1 }, "a renewal of the keeper")
				if tc.handoff {
					armAfterFreshRenewal(t, leaser.Load(), &armed)
				}
			})

			var err error
			if tc.promote {
				db := openEntryFollower(t, "file://"+t.TempDir(), migrations...)
				var ok bool
				if ok, err = db.TryPromote(context.Background()); ok {
					t.Fatal("TryPromote succeeded")
				}
				if db.IsLeader() {
					t.Fatal("IsLeader is true after the failed promotion")
				}
			} else {
				baseline := goroutineBaseline()
				var db *DB
				if db, err = openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), "file://"+t.TempDir(), RoleWriter, migrations...); err == nil {
					db.Close()
					t.Fatal("Open succeeded")
				}
				// The failed Open leaves no goroutine: no keeper, no store, no handle.
				waitFor(t, 3*time.Second, func() bool {
					runtime.GC()
					return runtime.NumGoroutine() <= baseline
				}, fmt.Sprintf("goroutines to return to the baseline %d", baseline))
			}
			switch {
			case tc.handoff && (!errors.Is(err, litestream.ErrLeaseNotHeld) || !strings.Contains(err.Error(), "renew boom")):
				t.Fatalf("the entry failed with %v, want the failed handoff renewal", err)
			case !tc.handoff && (errors.Is(err, litestream.ErrLeaseNotHeld) || !strings.Contains(err.Error(), "migration 2")):
				t.Fatalf("the entry failed with %v, want the error of the migration", err)
			}
			if tc.handoff && afterArm.Load() < 2 {
				t.Fatalf("the handoff renewed %d times, want a second renewal", afterArm.Load())
			}
			if owner := lockOwner(lock); owner != "" {
				t.Fatalf("the lock is still held by %q: the entry released an older lease", owner)
			}
		})
	}
}

func TestFirstLoopRenewAfterEntrySucceeds(t *testing.T) {
	// The keeper renews during a migration of one LeaseTTL, and the lease loop then
	// renews the lease of the handoff: its first renewal succeeds, and nothing demotes.
	for _, promote := range []bool{false, true} {
		t.Run(map[bool]string{false: "open", true: "promotion"}[promote], func(t *testing.T) {
			lock := &fakeLock{}
			leaser := installEntryLeaser(t, lock, nil)
			var slow atomic.Bool
			installMigrationHook(t, func() {
				if slow.Load() {
					time.Sleep(entryTTL)
				}
			})
			var demoted atomic.Bool
			var db *DB
			if promote {
				db = openEntryFollower(t, newFilledReplica(t), hookMigration)
				db.OnDemote(func(error) { demoted.Store(true) })
				slow.Store(true)
				if ok, err := db.TryPromote(context.Background()); !ok || err != nil {
					t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
				}
			} else {
				slow.Store(true)
				var err error
				if db, err = openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), "file://"+t.TempDir(), RoleWriter, hookMigration); err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.OnDemote(func(error) { demoted.Store(true) })
			}
			fl := leaser.Load()
			after := fl.renewOK.Load()
			waitFor(t, 2*entryTTL, func() bool { return fl.renewOK.Load() >= after+2 }, "two renewals of the lease loop")
			// Stop the loop, so no renewal runs between the reads below.
			db.loopCancel()
			db.wg.Wait()
			if demoted.Load() || !db.IsLeader() {
				t.Fatal("the lease loop demoted after the writer entry")
			}
			db.mu.Lock()
			etag := db.lease.ETag
			db.mu.Unlock()
			if want := lockETag(lock); etag != want {
				t.Fatalf("the leader holds ETag %s, the lock has %s", etag, want)
			}
		})
	}
}

func TestLoopDoesNotRenewBeforeHandoff(t *testing.T) {
	// The lease loop ticks while a promotion runs. It does not renew before the handoff:
	// while the renewal of the handoff runs, IsLeader is false and returns, because that
	// renewal does not hold db.mu. No two renewals run at the same time.
	lock := &fakeLock{}
	var armed atomic.Bool
	var entry atomic.Pointer[DB]
	isLeader := make(chan bool, 1) // the answer of IsLeader during the handoff renewal
	leaser := installEntryLeaser(t, lock, func(f *fakeLeaser) {
		f.renewHook = func(int64) (time.Duration, error) {
			if !armed.CompareAndSwap(true, false) {
				return 0, nil
			}
			answer := make(chan bool, 1)
			go func() { answer <- entry.Load().IsLeader() }()
			select {
			case l := <-answer:
				isLeader <- l
			case <-time.After(entryTTL / 3): // the safe renewal deadline is further away
				close(isLeader) // IsLeader waits: the renewal holds db.mu
			}
			return 0, nil
		}
	})
	installMigrationHook(t, func() { armAfterFreshRenewal(t, leaser.Load(), &armed) })
	db := openEntryFollower(t, newFilledReplica(t), hookMigration)
	entry.Store(db)

	if ok, err := db.TryPromote(context.Background()); !ok || err != nil {
		t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
	}
	select {
	case l, answered := <-isLeader:
		if !answered {
			t.Fatal("IsLeader waited while the renewal of the handoff ran: the renewal holds db.mu")
		}
		if l {
			t.Fatal("IsLeader was true while the renewal of the handoff ran")
		}
	default:
		t.Fatal("the hook never saw the renewal of the handoff")
	}
	if n := leaser.Load().renewMaxInFlight.Load(); n != 1 {
		t.Fatalf("%d renewals ran at the same time, want 1", n)
	}
}

func TestSlowAcquireResponseKeepsLeaseOrFails(t *testing.T) {
	// The response of the acquire arrives after four fifths of LeaseTTL. The entry then
	// holds the lease without a gap, or fails with an error that wraps ErrLeaseNotHeld.
	for _, frac := range []int{80, 90} {
		t.Run(fmt.Sprintf("%d percent", frac), func(t *testing.T) {
			lock := &fakeLock{}
			probe := newPeerProbe(lock)
			installEntryLeaser(t, lock, func(f *fakeLeaser) {
				f.acquireDelay = entryTTL * time.Duration(frac) / 100
				f.onAcquired = probe.start
			})
			stores := installStoreRecorder(t, nil)

			db, err := openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), "file://"+t.TempDir(), RoleWriter)
			if err != nil {
				probe.finish()
				if !errors.Is(err, litestream.ErrLeaseNotHeld) {
					t.Fatalf("Open = %v, want success or an error that wraps ErrLeaseNotHeld", err)
				}
				if n := stores.running(); n != 0 {
					t.Fatalf("%d replication stores still run after the failed Open", n)
				}
				return
			}
			defer db.Close()
			time.Sleep(2 * entryTTL)
			if n := probe.finish(); n != 0 {
				t.Fatalf("a peer acquired the lease %d times while the entry succeeded", n)
			}
			if !db.IsLeader() {
				t.Fatal("the writer demoted after a slow acquire response")
			}
		})
	}
}

// peerProbe tries to acquire a lock as a peer every twentieth of entryTTL, from start to
// finish, and counts the acquires that succeed.
type peerProbe struct {
	lock *fakeLock
	once sync.Once
	stop chan struct{}
	done chan struct{}
	ran  atomic.Bool
	won  atomic.Int64
}

func newPeerProbe(lock *fakeLock) *peerProbe {
	return &peerProbe{lock: lock, stop: make(chan struct{}), done: make(chan struct{})}
}

// start starts the probe. A start after finish does nothing.
func (p *peerProbe) start() {
	p.once.Do(func() {
		p.ran.Store(true)
		go p.run()
	})
}

func (p *peerProbe) run() {
	defer close(p.done)
	peer := &fakeLeaser{lock: p.lock, base: "peer", ttl: entryTTL}
	for {
		select {
		case <-p.stop:
			return
		case <-time.After(entryTTL / 20):
		}
		if _, err := peer.AcquireLease(context.Background()); err == nil {
			p.won.Add(1)
		}
	}
}

// finish stops the probe and returns the number of acquires that succeeded.
func (p *peerProbe) finish() int64 {
	p.once.Do(func() {})
	close(p.stop)
	if p.ran.Load() {
		<-p.done
	}
	return p.won.Load()
}

func TestSlowHandoffRenewalRenewsAgainOrFails(t *testing.T) {
	// The response of the renewal of the handoff arrives late. With little time left
	// before its safe renewal deadline, the entry renews again and holds the lease without
	// a gap. With the deadline passed, the entry fails.
	for _, tc := range []struct {
		frac    int // the delay of the response, in percent of LeaseTTL
		succeed bool
	}{{60, true}, {90, false}} {
		t.Run(fmt.Sprintf("%d percent", tc.frac), func(t *testing.T) {
			const ttl = 1200 * time.Millisecond
			lock := &fakeLock{}
			var armed atomic.Bool
			var afterArm atomic.Int64
			probe := newPeerProbe(lock)
			leaser := installEntryLeaser(t, lock, func(f *fakeLeaser) {
				f.onAcquired = probe.start
				f.renewHook = func(int64) (time.Duration, error) {
					if !armed.Load() {
						return 0, nil
					}
					if afterArm.Add(1) == 1 {
						return ttl * time.Duration(tc.frac) / 100, nil
					}
					return 0, nil
				}
			})
			installMigrationHook(t, func() { armAfterFreshRenewal(t, leaser.Load(), &armed) })
			stores := installStoreRecorder(t, nil)

			db, err := Open(context.Background(), Config{
				LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), BackupTo: "file://" + t.TempDir(),
				Role: RoleWriter, Owner: "node", LeaseTTL: ttl, Migrations: []string{itemsSchema, hookMigration},
			})
			if !tc.succeed {
				probe.finish()
				if err == nil {
					db.Close()
					t.Fatal("Open succeeded after the renewal of the handoff outlived its deadline")
				}
				if !errors.Is(err, litestream.ErrLeaseNotHeld) {
					t.Fatalf("Open = %v, want an error that wraps ErrLeaseNotHeld", err)
				}
				if n := stores.running(); n != 0 {
					t.Fatalf("%d replication stores still run after the failed Open", n)
				}
				return
			}
			if err != nil {
				probe.finish()
				t.Fatalf("Open: %v", err)
			}
			defer db.Close()
			if n := afterArm.Load(); n < 2 {
				t.Fatalf("the handoff renewed %d times, want a second renewal after the late response", n)
			}
			time.Sleep(2 * ttl)
			if n := probe.finish(); n != 0 {
				t.Fatalf("a peer acquired the lease %d times after the late handoff renewal", n)
			}
			if !db.IsLeader() {
				t.Fatal("the writer demoted after the late handoff renewal")
			}
		})
	}
}

// promoteAndClose runs TryPromote with ctx, calls Close once entered is closed, and checks
// that Close returns, that the promotion ends with ErrClosed or a context error, and
// that no goroutine stays behind.
func promoteAndClose(t *testing.T, db *DB, lock *fakeLock, ctx context.Context, entered <-chan struct{}, baseline int) {
	t.Helper()
	type result struct {
		ok  bool
		err error
	}
	promoted := make(chan result, 1)
	if ctx != nil {
		go func() {
			ok, err := db.TryPromote(ctx)
			promoted <- result{ok, err}
		}()
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the promotion never reached the step under test")
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return during the promotion")
	}
	if ctx != nil {
		select {
		case r := <-promoted:
			if r.ok || !(errors.Is(r.err, ErrClosed) || errors.Is(r.err, context.Canceled)) {
				t.Fatalf("TryPromote = (%v, %v), want ErrClosed or a context error", r.ok, r.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("TryPromote did not return after Close")
		}
	}
	if db.IsLeader() {
		t.Fatal("IsLeader is true after Close")
	}
	waitFor(t, 3*time.Second, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline
	}, fmt.Sprintf("goroutines to return to the baseline %d", baseline))
}

// goroutineBaseline returns the number of goroutines after a collection.
func goroutineBaseline() int {
	runtime.GC()
	return runtime.NumGoroutine()
}

func TestCloseDuringTryPromote(t *testing.T) {
	// Close during a step of a TryPromote with a context that never ends: Close returns,
	// the promotion returns ErrClosed or a context error, and the lock is free. The start
	// of replication runs under db.mu, so Close must end the entry before it takes db.mu.
	for _, step := range []string{"restore", "replication start"} {
		t.Run(step, func(t *testing.T) {
			lock := &fakeLock{}
			installFakeLeaser(t, lock)
			replicaDir := newFilledReplica(t)
			baseline := goroutineBaseline()
			db := openEntryFollower(t, replicaDir)
			entered := make(chan struct{})
			var once sync.Once
			stall := func(ctx context.Context) {
				once.Do(func() { close(entered) })
				_ = sleepCtx(ctx, 10*time.Second)
			}
			if step == "restore" {
				installRestoreHook(t, stall)
			} else {
				installStoreRecorder(t, stall)
			}

			promoteAndClose(t, db, lock, context.Background(), entered, baseline)
			if owner := lockOwner(lock); owner != "" {
				t.Fatalf("the lock is still held by %q after the cancelled promotion", owner)
			}
		})
	}
}

func TestCloseDuringLoopPromote(t *testing.T) {
	// Close during the restore of a promotion of the lease loop: Close returns, and no
	// goroutine stays behind.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	replicaDir := newFilledReplica(t)
	entered := make(chan struct{})
	var once sync.Once
	installRestoreHook(t, func(ctx context.Context) {
		once.Do(func() { close(entered) })
		_ = sleepCtx(ctx, 10*time.Second)
	})
	baseline := goroutineBaseline()
	db, err := Open(context.Background(), Config{
		LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), BackupTo: replicaDir,
		Role: RoleFollower, Owner: "node", LeaseTTL: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	promoteAndClose(t, db, lock, nil, entered, baseline)
}

func TestCloseDuringBlockedAcquire(t *testing.T) {
	// Close while a TryPromote waits in AcquireLease and the lease loop waits for
	// promoteMu: Close returns, the promotion returns ErrClosed or a context error, and
	// no goroutine stays behind.
	lock := &fakeLock{}
	lock.steal("other", time.Minute) // the loop's own acquires fail at once
	installFakeLeaser(t, lock)
	baseline := goroutineBaseline()
	db, err := Open(context.Background(), Config{
		LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), BackupTo: "file://" + t.TempDir(),
		Role: RoleFollower, Owner: "node", LeaseTTL: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	go func() {
		time.Sleep(300 * time.Millisecond) // three ticks: the loop now waits for promoteMu
		close(entered)
	}()
	promoteAndClose(t, db, lock, context.WithValue(context.Background(), blockAcquireKey{}, true), entered, baseline)
}

// The tests below pin that the public handle accepts a write only while the instance is
// the leader. A writer entry turns the handle writable only in its publication.

// writeLoop writes through the public handle of an instance in a loop, until stop.
type writeLoop struct {
	stopC    chan struct{}
	done     chan struct{}
	attempts atomic.Int64 // every write that the loop tried
	accepted atomic.Int64 // the writes that the handle accepted
}

// startWriteLoop starts a loop that inserts rows into items through db.DB.
func startWriteLoop(db *DB) *writeLoop {
	w := &writeLoop{stopC: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for {
			select {
			case <-w.stopC:
				return
			default:
			}
			w.attempts.Add(1)
			if _, err := db.ExecContext(context.Background(), `INSERT INTO items (name) VALUES ('loop')`); err == nil {
				w.accepted.Add(1)
			}
		}
	}()
	return w
}

// waitForWrites waits until the loop has tried n more writes. It runs in a migration of
// a writer entry, which holds db.mu. So a timeout reports an error and returns, and the
// entry can release db.mu, instead of stopping the goroutine with db.mu held.
func (w *writeLoop) waitForWrites(t *testing.T, n int64) {
	t.Helper()
	start := w.attempts.Load()
	deadline := time.Now().Add(2 * time.Second)
	for w.attempts.Load() < start+n {
		if !time.Now().Before(deadline) {
			t.Errorf("the loop tried %d writes during the entry, want %d", w.attempts.Load()-start, n)
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// stop ends the loop and returns the number of writes that the handle accepted.
func (w *writeLoop) stop() int64 {
	close(w.stopC)
	<-w.done
	return w.accepted.Load()
}

func TestPromoteAcceptsNoWriteWhileRenewalsBlock(t *testing.T) {
	// Every renewal of a promotion blocks, so the entry fails at its safe renewal
	// deadline. A write through the public handle fails at every moment of the promotion,
	// and the handle is read-only after the entry failed.
	lock := &fakeLock{}
	leaser := installEntryLeaser(t, lock, nil)
	var writes *writeLoop
	// The migration runs inside the entry: it waits until the loop has tried writes there.
	installMigrationHook(t, func() { writes.waitForWrites(t, 20) })
	db := openEntryFollower(t, newFilledReplica(t), hookMigration)
	leaser.Load().renewBlocks.Store(true) // the leaser of db; the replica is filled
	writes = startWriteLoop(db)

	ok, err := db.TryPromote(context.Background())
	accepted := writes.stop()
	if ok || !errors.Is(err, litestream.ErrLeaseNotHeld) {
		t.Fatalf("TryPromote = (%v, %v), want false and an error that wraps ErrLeaseNotHeld", ok, err)
	}
	if accepted != 0 {
		t.Fatalf("the public handle accepted %d of %d writes during a promotion that failed", accepted, writes.attempts.Load())
	}
	if db.IsLeader() {
		t.Fatal("IsLeader is true after the failed promotion")
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO items (name) VALUES ('after')`); err == nil {
		t.Fatal("the handle accepts writes after the failed promotion")
	}
}

func TestPromoteAcceptsNoWriteWhenMigrationFails(t *testing.T) {
	// A migration of a promotion fails, so the entry fails. A write through the public
	// handle fails at every moment of the promotion.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	var writes *writeLoop
	installMigrationHook(t, func() { writes.waitForWrites(t, 20) })
	db := openEntryFollower(t, newFilledReplica(t), hookMigration, `THIS IS NOT VALID SQL`)
	writes = startWriteLoop(db)

	ok, err := db.TryPromote(context.Background())
	accepted := writes.stop()
	if ok || err == nil || !strings.Contains(err.Error(), "migration 2") {
		t.Fatalf("TryPromote = (%v, %v), want false and the error of the migration", ok, err)
	}
	if accepted != 0 {
		t.Fatalf("the public handle accepted %d of %d writes during a promotion that failed", accepted, writes.attempts.Load())
	}
	if db.IsLeader() {
		t.Fatal("IsLeader is true after the failed promotion")
	}
	if _, err := db.ExecContext(context.Background(), `INSERT INTO items (name) VALUES ('after')`); err == nil {
		t.Fatal("the handle accepts writes after the failed promotion")
	}
}

// installPublishBarrier makes each writer entry wait just before its publication, until
// release. reached is closed when the first entry waits there.
func installPublishBarrier(t *testing.T) (reached <-chan struct{}, release func()) {
	t.Helper()
	r, rel := make(chan struct{}), make(chan struct{})
	var reachOnce, releaseOnce sync.Once
	release = func() { releaseOnce.Do(func() { close(rel) }) }
	prev := publishHook
	publishHook = func() {
		reachOnce.Do(func() { close(r) })
		<-rel
	}
	t.Cleanup(func() {
		release()
		publishHook = prev
	})
	return r, release
}

func TestNoWriteBeforeThePublication(t *testing.T) {
	// A promotion waits just before its publication: the renewal of the handoff has
	// succeeded, and the lease and the leadership are not published yet. A write that
	// starts through the pool fails there, and IsLeader is false. After the publication,
	// IsLeader is true and the same write succeeds.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	db := openEntryFollower(t, newFilledReplica(t))
	reached, release := installPublishBarrier(t)

	promoted := make(chan error, 1)
	go func() {
		ok, err := db.TryPromote(ctx)
		if err == nil && !ok {
			err = errors.New("TryPromote returned false")
		}
		promoted <- err
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("the promotion never reached its publication")
	}
	if db.IsLeader() {
		t.Fatal("IsLeader is true before the publication")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('before')`); err == nil {
		t.Fatal("the pool accepted a write before the publication")
	}

	release()
	select {
	case err := <-promoted:
		if err != nil {
			t.Fatalf("TryPromote: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the promotion did not end after the barrier")
	}
	if !db.IsLeader() {
		t.Fatal("IsLeader is false after the publication")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after')`); err != nil {
		t.Fatalf("the pool rejects a write after the publication: %v", err)
	}
	if got := strings.Join(itemNames(t, db), ","); got != "v1,after" {
		t.Fatalf("the writer reads %q, want v1,after", got)
	}
}

// extraSchema is a migration that only the instance under test runs.
const extraSchema = `CREATE TABLE IF NOT EXISTS extra (k TEXT)`

func TestWriterEntryThenWriteSucceeds(t *testing.T) {
	// After a writer entry that succeeded, a write through the public handle succeeds at
	// once, and the migrations of the entry are applied: at Open, at a promotion of the
	// lease loop, and at a TryPromote of an OnDemandPromotion follower.
	ctx := context.Background()
	assertWritable := func(t *testing.T, db *DB) {
		t.Helper()
		if !db.IsLeader() {
			t.Fatal("the instance does not lead after its writer entry")
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO extra (k) VALUES ('v')`); err != nil {
			t.Fatalf("a write right after the writer entry failed: %v", err)
		}
	}
	t.Run("open", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		db, err := openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), "file://"+t.TempDir(), RoleWriter, extraSchema)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		assertWritable(t, db)
	})
	t.Run("promotion", func(t *testing.T) {
		lock := &fakeLock{}
		installFakeLeaser(t, lock)
		replicaDir := "file://" + t.TempDir()
		leader, err := Open(ctx, Config{
			LocalPath: filepath.Join(t.TempDir(), "leader.sqlite3"), BackupTo: replicaDir,
			Role: RoleWriter, Owner: "leader", LeaseTTL: 300 * time.Millisecond, Migrations: []string{itemsSchema},
		})
		if err != nil {
			t.Fatal(err)
		}
		db, err := Open(ctx, Config{
			LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), BackupTo: replicaDir,
			Role: RoleAuto, Owner: "node", LeaseTTL: 300 * time.Millisecond, Migrations: []string{itemsSchema, extraSchema},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := leader.Close(); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, db.IsLeader, "the lease loop to promote")
		assertWritable(t, db)
	})
	t.Run("on-demand", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		db := openEntryFollower(t, newFilledReplica(t), extraSchema)
		if ok, err := db.TryPromote(ctx); !ok || err != nil {
			t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
		}
		assertWritable(t, db)
	})
}

// migratedRow is a migration that writes the row "migrated" once.
const migratedRow = `INSERT INTO items (name) SELECT 'migrated' WHERE NOT EXISTS (SELECT 1 FROM items WHERE name = 'migrated')`

func TestMigrationRowsReachTheReplica(t *testing.T) {
	// A migration that writes a row ships it: a fresh restore after Close holds it, at
	// Open and at a promotion.
	ctx := context.Background()
	t.Run("open", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		replicaDir := "file://" + t.TempDir()
		db, err := openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), replicaDir, RoleWriter, migratedRow)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(restoreNames(t, ctx, replicaDir), ","); got != "migrated" {
			t.Fatalf("a fresh restore holds %q, want migrated", got)
		}
	})
	t.Run("promotion", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		replicaDir := newFilledReplica(t)
		db := openEntryFollower(t, replicaDir, migratedRow)
		if ok, err := db.TryPromote(ctx); !ok || err != nil {
			t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(restoreNames(t, ctx, replicaDir), ","); got != "v1,migrated" {
			t.Fatalf("a fresh restore holds %q, want v1,migrated", got)
		}
	})
}

// holdFileOpen opens a connection to the database at path and keeps it open until
// release, or until the end of the test. While it is open, no other close is the last
// close of the file, so SQLite runs no checkpoint at such a close, and the WAL keeps its
// frames.
func holdFileOpen(t *testing.T, path string) (release func()) {
	t.Helper()
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := raw.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.PingContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			_ = conn.Close()
			_ = raw.Close()
		})
	}
	t.Cleanup(release)
	return release
}

// installNoMonitor makes each litestream store that a writer opens run no monitor, so
// litestream syncs only when s3lite asks it to: at Sync, at a yield and at Close.
func installNoMonitor(t *testing.T) {
	t.Helper()
	prev := openStoreFunc
	openStoreFunc = func(ctx context.Context, store *litestream.Store) error {
		for _, d := range store.DBs() {
			d.MonitorInterval = 0
		}
		return prev(ctx, store)
	}
	t.Cleanup(func() { openStoreFunc = prev })
}

// walFrames returns the number of frames in the WAL of the database at path.
func walFrames(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path + "-wal")
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	const header, frameHeader, pageSize = 32, 24, 4096
	if fi.Size() < header {
		return 0
	}
	return (fi.Size() - header) / (frameHeader + pageSize)
}

func TestResumedTailSurvivesTheEntry(t *testing.T) {
	// A writer crashes with an unshipped tail in its WAL. Its next writer entry resumes
	// the file in place by the tenure proof, and runs a migration that writes a row. The
	// caller then writes a row through a pool that keeps no idle connection. litestream
	// runs no monitor, so it syncs first at Close. A fresh restore after Close holds the
	// tail, the row of the migration and the row of the caller.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := openEntryWriter(localPath, replicaDir, RoleWriter)
	if err != nil {
		t.Fatal(err)
	}
	release := holdFileOpen(t, localPath) // the crash below leaves the tail in the WAL
	for _, n := range []string{"v1", "v2"} {
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"tail-1", "tail-2"} { // committed, never shipped
		if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, n); err != nil {
			t.Fatal(err)
		}
	}
	simulateCrash(t, w1)
	if walFrames(t, localPath) == 0 {
		t.Fatal("the WAL holds no frames after the crash: the tail is not in the WAL")
	}

	restores := installRestoreCounter(t)
	installNoMonitor(t)
	// The migration runs on the writer connection: from there on, only the instance holds
	// the file open.
	installMigrationHook(t, release)
	lock.expire()
	w2, err := openEntryWriter(localPath, replicaDir, RoleWriter, hookMigration, migratedRow)
	if err != nil {
		t.Fatal(err)
	}
	assertWriterEntry(t, w2, restores.Load(), 0)
	w2.SetMaxIdleConns(0)
	if _, err := w2.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after')`); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	want := "v1,v2,tail-1,tail-2,migrated,after"
	if got := strings.Join(restoreNames(t, ctx, replicaDir), ","); got != want {
		t.Fatalf("a fresh restore holds %q, want %q", got, want)
	}
}

func TestZeroIdlePoolLosesNoFrame(t *testing.T) {
	// A caller sets the public pool to keep no idle connection, so each write opens and
	// closes a connection of its own. Rows that the caller writes right after the writer
	// entry, before the first sync of litestream, are in a fresh restore after Close:
	// the writer connection keeps the file open, so no close of the pool is the last.
	// litestream runs no monitor, so it syncs first at Close.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	replicaDir := "file://" + t.TempDir()
	localPath := filepath.Join(t.TempDir(), "node.sqlite3")

	w1, err := openEntryWriter(localPath, replicaDir, RoleWriter)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w1.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
		t.Fatal(err)
	}
	if err := w1.Close(); err != nil {
		t.Fatal(err)
	}

	installNoMonitor(t)
	w2, err := openEntryWriter(localPath, replicaDir, RoleWriter)
	if err != nil {
		t.Fatal(err)
	}
	w2.SetMaxIdleConns(0)
	want := []string{"v1"}
	for i := 0; i < 50; i++ {
		name := fmt.Sprintf("row-%d", i)
		if _, err := w2.ExecContext(ctx, `INSERT INTO items (name) VALUES (?)`, name); err != nil {
			t.Fatal(err)
		}
		want = append(want, name)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	if got := restoreNames(t, ctx, replicaDir); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("a fresh restore holds %v, want %v", got, want)
	}
}

func TestEntryWithAFullPublicPool(t *testing.T) {
	// A caller holds every connection of the public pool. A promotion still succeeds,
	// because the entry runs its migrations on the writer connection.
	installFakeLeaser(t, &fakeLock{})
	ctx := context.Background()
	db := openEntryFollower(t, newFilledReplica(t), extraSchema)
	db.SetMaxOpenConns(2)
	var held []*sql.Conn
	for i := 0; i < 2; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}

	promoteCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ok, err := db.TryPromote(promoteCtx)
	if !ok || err != nil {
		t.Fatalf("TryPromote with a full public pool = (%v, %v), want (true, nil)", ok, err)
	}
	for _, c := range held {
		_ = c.Close()
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO extra (k) VALUES ('v')`); err != nil {
		t.Fatalf("a write after the promotion failed: %v", err)
	}
}

// openerGoroutines returns the number of goroutines that open connections for a
// *sql.DB. Each open *sql.DB runs one.
func openerGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), "database/sql.(*DB).connectionOpener")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// writerOf returns the pool of the writer connection of db, or nil.
func writerOf(db *DB) *sql.DB {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.writerDB
}

// assertWriterClosed checks that w, the pool of a writer connection, is closed: it
// holds no connection, and its goroutine has ended. It also checks that db keeps no
// writer connection, and that the openers of db.DB and of no other pool of db run.
func assertWriterClosed(t *testing.T, db *DB, w *sql.DB, openers int) {
	t.Helper()
	if w == nil {
		t.Fatal("the writer entry opened no writer connection")
	}
	if n := w.Stats().OpenConnections; n != 0 {
		t.Fatalf("the writer connection still holds %d connections to the file", n)
	}
	if err := w.PingContext(context.Background()); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("a ping of the closed writer pool = %v, want sql: database is closed", err)
	}
	if got := writerOf(db); got != nil {
		t.Fatal("the instance still keeps a writer connection")
	}
	waitFor(t, 2*time.Second, func() bool { return openerGoroutines() <= openers }, "the goroutine of the writer pool to end")
}

func TestWriterConnectionIsClosed(t *testing.T) {
	// The writer connection closes at each end of the writer role: a failed entry, a
	// demotion, a yield and Close. No connection of it stays open, and no goroutine of it
	// stays. A follower refresh after the demotion replaces the local file.
	ctx := context.Background()
	t.Run("failed entry", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		var w *sql.DB
		var entry *DB
		installMigrationHook(t, func() { w = entry.writerDB }) // the entry holds db.mu
		db := openEntryFollower(t, newFilledReplica(t), hookMigration, `THIS IS NOT VALID SQL`)
		entry = db
		openers := openerGoroutines()
		if ok, err := db.TryPromote(ctx); ok || err == nil {
			t.Fatalf("TryPromote = (%v, %v), want the error of the migration", ok, err)
		}
		assertWriterClosed(t, db, w, openers)
	})
	t.Run("demotion", func(t *testing.T) {
		lock := &fakeLock{}
		installFakeLeaser(t, lock)
		replicaDir := "file://" + t.TempDir()
		db, err := Open(ctx, Config{
			LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), BackupTo: replicaDir,
			Role: RoleWriter, Owner: "node", LeaseTTL: 300 * time.Millisecond, Migrations: []string{itemsSchema},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('v1')`); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		w := writerOf(db)
		openers := openerGoroutines() - 1
		demoted := make(chan struct{})
		db.OnDemote(func(error) { close(demoted) })
		lock.steal("thief", time.Minute)
		select {
		case <-demoted:
		case <-time.After(3 * time.Second):
			t.Fatal("the writer did not demote")
		}
		// Stop the lease loop, so the demoted instance does not promote again.
		db.loopCancel()
		db.wg.Wait()
		assertWriterClosed(t, db, w, openers)

		// A peer leads and writes. The refresh of the demoted instance replaces its local
		// file with the state of the replica.
		lock.mu.Lock()
		lock.lease = nil
		lock.mu.Unlock()
		writeAsPeer(t, replicaDir, "peer")
		if advanced, err := db.Refresh(ctx); err != nil || !advanced {
			t.Fatalf("Refresh after the demotion = (%v, %v), want (true, nil)", advanced, err)
		}
		if got := strings.Join(itemNames(t, db), ","); got != "v1,peer" {
			t.Fatalf("the follower reads %q after the refresh, want v1,peer", got)
		}
	})
	t.Run("yield", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		db := openEntryFollower(t, newFilledReplica(t))
		openers := openerGoroutines()
		if ok, err := db.TryPromote(ctx); !ok || err != nil {
			t.Fatalf("TryPromote = (%v, %v), want (true, nil)", ok, err)
		}
		w := writerOf(db)
		if err := db.YieldLease(ctx); err != nil {
			t.Fatalf("YieldLease: %v", err)
		}
		assertWriterClosed(t, db, w, openers)
	})
	t.Run("close", func(t *testing.T) {
		installFakeLeaser(t, &fakeLock{})
		openers := openerGoroutines()
		db, err := openEntryWriter(filepath.Join(t.TempDir(), "node.sqlite3"), "file://"+t.TempDir(), RoleWriter)
		if err != nil {
			t.Fatal(err)
		}
		w := writerOf(db)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		assertWriterClosed(t, db, w, openers)
	})
}

func TestUnleasedWriterMigrates(t *testing.T) {
	// The unleased writer runs its migrations on the writer connection, and its handle
	// is writable after Open, with a file:// replica and with none. A failed migration
	// fails Open.
	ctx := context.Background()
	for _, replicated := range []bool{false, true} {
		t.Run(map[bool]string{false: "no replica", true: "file replica"}[replicated], func(t *testing.T) {
			cfg := Config{LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), Migrations: []string{itemsSchema, migratedRow}}
			if replicated {
				cfg.BackupTo = "file://" + t.TempDir()
			}
			db, err := Open(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if !db.IsLeader() {
				t.Fatal("the unleased writer does not lead")
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after')`); err != nil {
				t.Fatalf("the handle rejects a write after Open: %v", err)
			}
			if got := strings.Join(itemNames(t, db), ","); got != "migrated,after" {
				t.Fatalf("the writer reads %q, want migrated,after", got)
			}
			w := writerOf(db)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if w == nil || w.PingContext(ctx) == nil {
				t.Fatal("the writer connection is not closed after Close")
			}
			if replicated {
				if got := strings.Join(restoreNames(t, ctx, cfg.BackupTo), ","); got != "migrated,after" {
					t.Fatalf("a fresh restore holds %q, want migrated,after", got)
				}
			}

			cfg.LocalPath = filepath.Join(t.TempDir(), "broken.sqlite3")
			cfg.Migrations = []string{itemsSchema, `THIS IS NOT VALID SQL`}
			if db, err := Open(ctx, cfg); err == nil {
				db.Close()
				t.Fatal("Open succeeded with a failed migration")
			} else if !strings.Contains(err.Error(), "migration 1") {
				t.Fatalf("Open = %v, want the error of the migration", err)
			}
		})
	}
}

func TestDemoteFencesBeforeItClearsLeadership(t *testing.T) {
	// A demotion waits just after its fence. A write that starts through the pool fails
	// there, while IsLeader is still true: the handle is fenced before the leadership is
	// cleared and before replication stops. After the demotion, IsLeader is false, and
	// the write still fails.
	lock := &fakeLock{}
	installFakeLeaser(t, lock)
	ctx := context.Background()
	db, err := Open(ctx, Config{
		LocalPath: filepath.Join(t.TempDir(), "node.sqlite3"), BackupTo: "file://" + t.TempDir(),
		Role: RoleWriter, Owner: "node", LeaseTTL: 300 * time.Millisecond, Migrations: []string{itemsSchema},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('leader')`); err != nil {
		t.Fatalf("the leader rejects a write: %v", err)
	}

	reached, release := make(chan struct{}), make(chan struct{})
	prev := demoteFenceHook
	demoteFenceHook = func() {
		close(reached)
		<-release
	}
	t.Cleanup(func() { demoteFenceHook = prev })
	demoted := make(chan struct{})
	db.OnDemote(func(error) { close(demoted) })
	lock.steal("thief", time.Minute) // the next renewal of the lease loop fails

	select {
	case <-reached:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("the writer did not demote")
	}
	leader := db.IsLeader()
	_, writeErr := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('fenced')`)
	close(release)
	if !leader {
		t.Error("IsLeader is false just after the fence: the leadership was cleared before the fence")
	}
	if writeErr == nil {
		t.Error("the pool accepted a write just after the fence")
	}
	select {
	case <-demoted:
	case <-time.After(3 * time.Second):
		t.Fatal("the demotion did not end after the barrier")
	}
	if db.IsLeader() {
		t.Fatal("IsLeader is true after the demotion")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO items (name) VALUES ('after')`); err == nil {
		t.Fatal("the pool accepted a write after the demotion")
	}
}
