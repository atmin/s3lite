package s3lite

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/atmin/s3lite/internal/litestream"
	lss3 "github.com/atmin/s3lite/internal/litestream/s3"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/superfly/ltx"
)

// newLeaserFunc builds the leaser for a leased role. It is a package var so
// tests can inject a fake leaser without a conditional-write S3 backend; in
// production it is always newLeaser.
var newLeaserFunc = newLeaser

// errNonS3Backup reports that BackupTo is not an s3:// replica and so cannot be
// leased (leasing needs the object store's atomic conditional write). Open treats
// it as "no lease possible": RoleAuto degrades to the sole writer, while
// RoleWriter/RoleFollower — which demand a lease — surface it.
var errNonS3Backup = errors.New("s3lite: leasing requires an s3:// BackupTo")

// newLeaser builds a tenureLeaser over an s3.Leaser whose lock object lives at
// "<BackupTo path>/lock.json" on the same bucket as the replica, using the same S3
// settings as replication. The base of the lock owner is owner, or <hostname>:<pid>
// when owner is empty. newTenureLeaser wraps the client in a tenureClient, which
// reports the lock that each acquire replaced.
func newLeaser(ctx context.Context, s3cfg S3Config, backupURL string, ttl time.Duration, owner string, logger *slog.Logger) (litestream.Leaser, error) {
	u, err := url.Parse(backupURL)
	if err != nil {
		return nil, fmt.Errorf("s3lite: invalid BackupTo URL: %w", err)
	}
	if u.Scheme != "s3" {
		return nil, fmt.Errorf("%w (got %q)", errNonS3Backup, backupURL)
	}
	bucket := u.Host
	if bucket == "" {
		return nil, fmt.Errorf("s3lite: s3 BackupTo requires a bucket (got %q)", backupURL)
	}

	client, err := newS3APIClient(ctx, s3cfg)
	if err != nil {
		return nil, err
	}

	leaser := lss3.NewLeaser()
	leaser.Bucket = bucket
	leaser.Path = strings.TrimPrefix(u.Path, "/")
	leaser.TTL = ttl
	leaser.SetClient(client)
	leaser.SetLogger(logger)
	return newTenureLeaser(leaser, owner), nil
}

// opaqueOwnerID is the base of the lock owner that an encrypted instance publishes when
// the caller left Config.Owner empty: 16 random bytes, hex. This is lease policy, not part of the
// object format — litestream's default owner is hostname-derived, and an operator who
// encrypts the replica generally does not want machine names readable in lock.json.
// That object is not on the replica client's path and stays plaintext by design; the
// owner is the one field in it worth not publishing (see the README).
func opaqueOwnerID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("s3lite: generate opaque lease owner: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// newS3APIClient builds an S3 client for the leaser from S3Config, mirroring
// litestream's own endpoint handling so it works against the same S3-compatible
// providers (custom endpoint, path-style, checksum-when-required for MinIO/Scaleway).
func newS3APIClient(ctx context.Context, s3cfg S3Config) (*awss3.Client, error) {
	region := s3cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	opts := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(region)}
	if s3cfg.AccessKeyID != "" && s3cfg.SecretAccessKey != "" {
		opts = append(opts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(s3cfg.AccessKeyID, s3cfg.SecretAccessKey, ""),
		))
	}
	awscfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("s3lite: load aws config: %w", err)
	}
	return awss3.NewFromConfig(awscfg, func(o *awss3.Options) {
		if s3cfg.Endpoint == "" {
			return
		}
		ep := s3cfg.Endpoint
		if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			ep = "https://" + ep
		}
		o.BaseEndpoint = aws.String(ep)
		o.UsePathStyle = true
		if strings.HasPrefix(ep, "http://") {
			o.EndpointOptions.DisableHTTPS = true
		}
		// S3-compatible providers (MinIO, Scaleway, etc.) reject the aws-chunked
		// content encoding used by default checksum calculation in aws-sdk-go-v2.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	}), nil
}

// publishHook runs in a writer entry after the renewal of the handoff, and before the
// publication, without db.mu. It is nil in production; a test sets it to stop an entry
// there.
var publishHook func()

// becomeLeaderLocked ends a writer entry under the keeper k, after the restore decision
// and the restore. Its steps run in this order:
//  1. It removes the position sidecar and records the tenure. Both writes sync a file,
//     and such a sync can block, so they come before replication starts.
//  2. It starts replication.
//  3. It opens the writer connection, runs the migrations on it and pings it, by
//     openWriterLocked. The public handle stays read-only.
//  4. It hands off: k renews once more. Then one critical section of db.mu publishes the
//     lease and the leadership, and turns the public handle writable. Nothing that can
//     block or fail comes after the publication.
//
// Every step before the publication takes the context of k, so a lost lease ends the
// step. After each step the entry checks k. When k is not live, the entry stops the
// replication that it started with a cancelled context, then closes the writer
// connection, and returns the cause. It does the same when a step fails. The public
// handle was never writable, so a failed entry leaves no accepted write. The caller then
// ends the entry with endEntry. restored records whether entering the writer role
// replaced the local file with the replica (a takeover) or resumed it in place; it is
// surfaced by LastPromoteOutcome.
//
// The caller must hold db.mu. The renewal of the handoff runs without it, so
// becomeLeaderLocked releases db.mu for that renewal and takes it again for the
// publication.
func (db *DB) becomeLeaderLocked(k *leaseKeeper, restored bool) error {
	ctx := k.ctx
	// Local writes make the position sidecar false, so it goes before the writable open.
	if err := removeSidecar(db.replicaPosPath()); err != nil {
		return err
	}
	db.recordTenure(k.lease(), restored)
	// Becoming leader invalidates any clean-shutdown marker: from now until our next
	// clean Close the local file is being written, so a stale marker must never later be
	// mistaken for "cleanly closed and unchanged." A failed removal is still safe — a
	// later restart's replica will have advanced past the stale marker, forcing a restore.
	if err := os.Remove(db.cleanShutdownPath()); err != nil && !os.IsNotExist(err) {
		db.logger.Warn("s3lite: clearing clean-shutdown marker failed", "error", err)
	}
	if err := k.cause(); err != nil {
		return err
	}

	if err := db.startReplicationLocked(ctx); err != nil {
		return err
	}
	// From here on a failure stops the replication that the entry started, as demote does:
	// a lost lease may already belong to another writer, so no final sync. The writer
	// connection closes only after replication has stopped.
	fail := func(err error) error {
		db.stopReplicationLocked(canceledContext())
		_ = db.closeWriterLocked()
		return err
	}
	if err := k.cause(); err != nil {
		return fail(err)
	}
	if err := db.openWriterLocked(ctx); err != nil {
		return fail(err)
	}
	if err := k.cause(); err != nil {
		return fail(err)
	}

	db.mu.Unlock()
	lease, err := k.handoff()
	if publishHook != nil {
		publishHook()
	}
	db.mu.Lock()
	if err != nil {
		return fail(err)
	}
	// One publication: the lease loop sees a leader only with a lease that outlives its
	// first tick, and the public handle turns writable only for a leader.
	db.lease = lease
	db.isLeader = true
	db.connector.setMode(false)
	// A writer entry settles any unshipped-tail obligation: the tail either shipped via
	// self-succession or was discarded by the restore proof. Clearing eager returns an
	// on-demand follower to passivity after recovery (see followerTick / initEagerRecovery).
	db.eager = false
	db.promoteOutcome = PromoteOutcome{Restored: restored, Generation: lease.Generation}
	db.promoteOutcomeValid = true
	return nil
}

// endEntry ends a writer entry that failed with err. It stops the keeper k and releases
// the newest lease of k, the result of the last renewal that succeeded, not the lease of
// the acquire. The release outlives a cancelled entry, bounded by the expiry of that
// lease. The replication that the entry started is already stopped.
//
// It returns the error of the entry: the cause of a lost lease, which wraps
// litestream.ErrLeaseNotHeld; ErrClosed when Close ended the entry; the error of the
// context of the caller when the caller ended it; and err otherwise.
func (db *DB) endEntry(k *leaseKeeper, err error) error {
	lease := k.stop()
	cause := k.cause()
	releaseCtx, cancel := context.WithDeadline(context.WithoutCancel(k.parent), lease.ExpiresAt)
	db.releaseQuietly(releaseCtx, lease)
	cancel()
	switch {
	case cause == nil:
		return err
	case errors.Is(cause, litestream.ErrLeaseNotHeld):
		if err != cause {
			db.logger.Warn("s3lite: the writer entry stopped after the lease was lost", "error", err)
		}
		return cause
	case db.shutdownCtx != nil && db.shutdownCtx.Err() != nil:
		return ErrClosed
	default:
		return cause
	}
}

// recordTenure records the lock owner of lease in the tenure sidecar, so a later writer
// entry of this file (a crash and a restart on this machine) can prove by the tenure
// proof that no other instance acquired the lease since. See tenureProofOK.
// Best-effort: without the record, a later entry falls back to a conservative restore.
//
// The local file must be durable before its tenure is recorded. Otherwise a power loss
// could keep the new sidecar and bring back an old file, which the next acquire would
// then resume. So every entry syncs the directory first, also an entry that resumed: an
// earlier entry may have restored the file with a failed sync, and a clean marker may
// then have let this entry resume. When the sync fails, the sidecar is removed and no
// tenure is recorded. Where a directory sync is not supported, an entry that resumed
// records its tenure, and an entry that restored records none.
func (db *DB) recordTenure(lease *litestream.Lease, restored bool) {
	if err := syncDirFunc(filepath.Dir(db.cfg.LocalPath)); err != nil {
		unsupported := errors.Is(err, errDirSyncUnsupported)
		if !unsupported || restored {
			if !unsupported {
				db.logger.Warn("s3lite: syncing the directory before recording the tenure failed; this tenure records no lock owner, and a later self-succession will restore", "error", err)
			}
			if err := removeSidecar(db.leaseGenPath()); err != nil {
				db.logger.Warn("s3lite: removing the tenure sidecar failed", "error", err)
			}
			return
		}
	}
	if err := writeTenure(db.leaseGenPath(), lease.Owner); err != nil {
		db.logger.Warn("s3lite: recording the tenure failed; a later self-succession will restore instead of resuming", "error", err)
	}
}

// stopReplicationLocked closes the litestream store and clears the replication
// fields. The caller must hold db.mu. Pass a cancelled context to stop without a
// final network sync (used on demotion, where we must cease writes immediately).
func (db *DB) stopReplicationLocked(ctx context.Context) error {
	var err error
	if db.store != nil {
		err = db.store.Close(ctx)
	}
	// Carry the replica's last successful sync forward before dropping the store:
	// the next promote builds a fresh litestream DB whose timestamp restarts at
	// zero, and ReplicationStatus floors on this so a re-promoted writer is not
	// misread as never-synced (which a health monitor would treat as a stall).
	if db.lsDB != nil {
		if at := db.lsDB.LastSuccessfulSyncAt(); at.After(db.lastSyncAt) {
			db.lastSyncAt = at
		}
	}
	db.store = nil
	db.lsDB = nil
	return err
}

// yieldRequest is a YieldLease call handed to the leaseLoop goroutine to execute, so the
// yield is serialized with renew, follower-tick, and refresh by construction (they all run
// on that one goroutine). reply is buffered so the loop never blocks delivering the result.
type yieldRequest struct {
	ctx   context.Context
	reply chan error
}

// startLeaseLoop launches the background renew/promotion goroutine. Called once
// at the end of Open for leased roles.
func (db *DB) startLeaseLoop() {
	db.yieldC = make(chan yieldRequest)
	db.loopDone = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	db.loopCancel = cancel
	db.wg.Add(1)
	go db.leaseLoop(ctx)
}

// leaseLoop is the single goroutine that drives lease state. As leader it renews
// at TTL/3 and demotes on any renew failure (fencing); as follower it polls to
// acquire the lease and promotes on success, and — when FollowerRefreshInterval is
// set — refreshes its read-only snapshot on that separate cadence. Keeping renew,
// promote, and refresh in one goroutine means they never run concurrently within an
// instance; promoteMu additionally guards refresh/promote against TryPromote
// callers. It exits when ctx is cancelled.
func (db *DB) leaseLoop(ctx context.Context) {
	defer db.wg.Done()
	// Signal YieldLease callers that the loop has exited, so one that enqueues a request as
	// the loop is tearing down (a racing Close) does not block forever waiting for a reply.
	defer close(db.loopDone)

	interval := db.leaseTTL / 3
	if interval <= 0 {
		interval = time.Second
	}
	leaseTicker := time.NewTicker(interval)
	defer leaseTicker.Stop()

	// Optional follower-refresh ticker on its own cadence. When refresh is disabled
	// refreshC stays nil, so its select case blocks forever and never fires.
	var refreshC <-chan time.Time
	if db.cfg.FollowerRefreshInterval > 0 {
		refreshTicker := time.NewTicker(db.cfg.FollowerRefreshInterval)
		defer refreshTicker.Stop()
		refreshC = refreshTicker.C
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-leaseTicker.C:
			db.mu.Lock()
			leader := db.isLeader
			db.mu.Unlock()

			if leader {
				if err := db.tryRenew(ctx); err != nil {
					db.demote(err)
				}
			} else {
				db.followerTick(ctx)
			}
		case <-refreshC:
			if _, err := db.refreshFollowerOnce(ctx); err != nil && ctx.Err() == nil {
				db.logger.Warn("s3lite: follower refresh failed", "error", err)
			}
		case req := <-db.yieldC:
			// Run the yield on this goroutine so it cannot race renew/follower-tick/refresh;
			// the reply channel is buffered, so this never blocks even if the caller gave up.
			req.reply <- db.doYield(req.ctx)
		}
	}
}

// tryRenew renews the held lease, bounded by a deadline derived from that lease so
// the renew can never outlive the lease it is protecting. It returns an error when
// the lease is lost OR cannot be confirmed before expiry — both demote the loop and
// stop replication before a successor could acquire, which is exactly what fencing
// requires. A renew interrupted by shutdown (the parent ctx is cancelled) returns
// nil so we do not tear down replication out from under Close.
func (db *DB) tryRenew(ctx context.Context) error {
	db.mu.Lock()
	lease := db.lease
	db.mu.Unlock()
	if lease == nil {
		return litestream.ErrLeaseNotHeld
	}

	// Bound the renew by the lease we currently hold: a hung renew (S3 requests have
	// no overall response timeout) would otherwise stall this single goroutine past
	// ExpiresAt while litestream keeps pushing from its own goroutines, and a
	// successor acquiring at expiry would overlap us. The margin is proportional
	// (leaseTTL/6) so short-TTL tests keep headroom; demote itself is local and fast.
	renewCtx, cancel := context.WithDeadline(ctx, lease.ExpiresAt.Add(-db.leaseTTL/6))
	defer cancel()
	newLease, err := db.leaser.RenewLease(renewCtx, lease)
	if err != nil {
		// Distinguish the two cancellation sources by testing the PARENT ctx, not
		// renewCtx: a parent cancellation is Close shutting us down (return nil, let
		// Close own teardown), whereas a renewCtx deadline with a live parent means
		// the renewal could not be confirmed before expiry and MUST demote. This is
		// the trap — getting it backwards would either demote on every clean Close or
		// never fence a black-holed renew.
		if ctx.Err() != nil {
			return nil // parent cancelled: shutting down; let Close handle teardown
		}
		return err // lease lost, or renew not confirmed before expiry → caller demotes
	}

	db.mu.Lock()
	db.lease = newLease
	db.mu.Unlock()
	return nil
}

// safeRenewDeadline is the safe renewal deadline of lease: ExpiresAt minus one sixth of
// LeaseTTL. A renewal of lease must return before it, and a holder that has no newer
// lease by then stops replicating. See INVARIANTS.md #2.
func (db *DB) safeRenewDeadline(lease *litestream.Lease) time.Time {
	return lease.ExpiresAt.Add(-db.leaseTTL / 6)
}

// leaseKeeper renews one lease during one writer entry, from the acquire until the
// handoff to the lease loop. Its goroutine renews at its start, and then every third of
// LeaseTTL. Each renewal is bounded by the safe renewal deadline of the lease that the
// keeper holds.
//
// The keeper is live while no renewal failed and the time is before the safe renewal
// deadline of its newest lease. When it stops being live, it cancels ctx and keeps the
// cause. Every step of the writer entry takes ctx, so a lost lease stops the entry.
type leaseKeeper struct {
	db *DB
	// parent bounds the renewals. When parent is cancelled, the keeper stops and its
	// cause is the error of parent: a shutdown or a cancelled caller, not a lost lease.
	parent context.Context
	ctx    context.Context
	cancel context.CancelCauseFunc

	stopC    chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	mu     sync.Mutex
	newest *litestream.Lease // the result of the last renewal that succeeded
	failed error             // the cause of a lost lease; nil while no renewal failed
}

// startLeaseKeeper starts a keeper for lease, the result of a successful AcquireLease.
// The context of the keeper derives from parent. The caller must call stop.
func (db *DB) startLeaseKeeper(parent context.Context, lease *litestream.Lease) *leaseKeeper {
	ctx, cancel := context.WithCancelCause(parent)
	k := &leaseKeeper{
		db:     db,
		parent: parent,
		ctx:    ctx,
		cancel: cancel,
		stopC:  make(chan struct{}),
		done:   make(chan struct{}),
		newest: lease,
	}
	go k.run()
	return k
}

// run renews until stop, a lost lease or the end of parent.
func (k *leaseKeeper) run() {
	defer close(k.done)
	interval := k.db.leaseTTL / 3
	if interval <= 0 {
		interval = time.Second
	}
	for {
		if !k.renew() {
			return
		}
		next := time.NewTimer(interval)
		deadline := time.NewTimer(time.Until(k.db.safeRenewDeadline(k.lease())))
		select {
		case <-next.C:
			deadline.Stop()
		case <-deadline.C:
			next.Stop()
			k.fail(errors.New("s3lite: no renewal before the safe renewal deadline"))
			return
		case <-k.stopC:
			next.Stop()
			deadline.Stop()
			return
		case <-k.parent.Done():
			next.Stop()
			deadline.Stop()
			return
		}
	}
}

// renew renews the newest lease once, bounded by its safe renewal deadline. It reports
// whether the keeper goes on. A renewal that ends with parent is a shutdown, as in
// tryRenew; any other error is a lost lease.
func (k *leaseKeeper) renew() bool {
	lease := k.lease()
	renewCtx, cancel := context.WithDeadline(k.parent, k.db.safeRenewDeadline(lease))
	newLease, err := k.db.leaser.RenewLease(renewCtx, lease)
	cancel()
	if err != nil {
		if k.parent.Err() == nil {
			k.fail(err)
		}
		return false
	}
	k.mu.Lock()
	k.newest = newLease
	k.mu.Unlock()
	return true
}

// fail records a lost lease, and cancels the context of the keeper with it as the cause.
func (k *leaseKeeper) fail(err error) {
	cause := fmt.Errorf("s3lite: writer entry: %w: %w", litestream.ErrLeaseNotHeld, err)
	k.mu.Lock()
	k.failed = cause
	k.mu.Unlock()
	k.cancel(cause)
	k.db.logger.Warn("s3lite: the lease was lost during the writer entry", "error", err)
}

// lease returns the newest lease of the keeper.
func (k *leaseKeeper) lease() *litestream.Lease {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.newest
}

// live reports whether no renewal failed, parent is not done, and the time is before the
// safe renewal deadline of the newest lease.
func (k *leaseKeeper) live() bool {
	return k.cause() == nil
}

// cause returns why the keeper is not live, or nil while it is live. A lost lease wraps
// litestream.ErrLeaseNotHeld. The end of parent returns the error of parent. stop does
// not change the cause.
func (k *leaseKeeper) cause() error {
	k.mu.Lock()
	failed, newest := k.failed, k.newest
	k.mu.Unlock()
	if failed != nil {
		return failed
	}
	if err := k.parent.Err(); err != nil {
		return err
	}
	if !time.Now().Before(k.db.safeRenewDeadline(newest)) {
		return fmt.Errorf("s3lite: writer entry: %w: the safe renewal deadline passed", litestream.ErrLeaseNotHeld)
	}
	return nil
}

// stop ends the renewals, waits for the goroutine of the keeper, and returns the newest
// lease. A renewal in flight completes first, so its result is not lost. stop then
// cancels ctx. It is safe to call more than once.
func (k *leaseKeeper) stop() *litestream.Lease {
	k.stopOnce.Do(func() { close(k.stopC) })
	<-k.done
	k.cancel(nil)
	return k.lease()
}

// handoff ends the keeper and returns a fresh lease for the lease loop. It stops the
// goroutine of the keeper, and then renews the newest lease, bounded by its safe
// renewal deadline. A response can be slow, and a lease is stamped before its request
// leaves. So handoff accepts a lease only when its safe renewal deadline is more than
// one third of LeaseTTL away, so that it outlives the first tick of the lease loop, and
// renews again otherwise. Each renewal that succeeds becomes the newest lease, so an
// entry that fails after it releases that lease.
func (k *leaseKeeper) handoff() (*litestream.Lease, error) {
	k.stop()
	for {
		if err := k.cause(); err != nil {
			return nil, err
		}
		if !k.renew() {
			return nil, k.cause()
		}
		lease := k.lease()
		if time.Until(k.db.safeRenewDeadline(lease)) > k.db.leaseTTL/3 {
			return lease, nil
		}
		k.db.logger.Info("s3lite: the renewal of the handoff returned late; renewing again",
			"safe_renewal_deadline", k.db.safeRenewDeadline(lease))
	}
}

// demoteFenceHook runs in demote just after the fence, without db.mu. It is nil in
// production; a test sets it to stop a demotion there.
var demoteFenceHook func()

// demote steps down from leader: it fences the handle first, then clears the
// leadership, stops replicating immediately (without a final network sync, to guarantee
// fencing) and fires OnDemote. The loop then continues as a follower and may re-acquire
// the lease later.
//
// demote runs on the lease loop goroutine, which alone ends the leadership of a leader:
// a yield runs on it too, and Close waits for it to exit. So the leadership cannot change
// between the check below and the critical section after the fence.
func (db *DB) demote(cause error) {
	db.mu.Lock()
	leader := db.isLeader
	db.mu.Unlock()
	if !leader {
		return
	}

	// Fence the handle read-only first, so the instance accepts no write after it stops
	// being the leader. The stable *sql.DB is untouched; in-flight connections are
	// rejected on next use and re-dialed query_only.
	db.connector.setMode(true)
	if demoteFenceHook != nil {
		demoteFenceHook()
	}

	db.mu.Lock()
	db.isLeader = false
	db.lease = nil
	// A demote's cancelled-context stop drops any writes since the last periodic sync, so
	// the local file may hold an unshipped tail. Under OnDemandPromotion the follower must
	// therefore stay eager (keep background-promoting) until a writer entry ships or discards
	// that tail — passivity here would silently park it. Cleared by becomeLeaderLocked.
	db.eager = true
	onDemote := db.onDemote
	// Stop with a cancelled context so store.Close does not attempt a final push:
	// a lost lease may already belong to another writer, and pushing now risks a
	// two-writer conflict. Any writes since the last periodic sync are dropped.
	db.stopReplicationLocked(canceledContext())
	// The writer connection closes only after replication has stopped.
	_ = db.closeWriterLocked()
	db.mu.Unlock()

	// Reset promotion backoff: a fresh demotion should attempt re-promotion promptly,
	// not inherit skip ticks from an earlier failure streak. demote runs on the loop
	// goroutine, so this is loop-confined like the fields it clears.
	db.promoteBackoff = 0
	db.promoteSkip = 0

	db.logger.Warn("s3lite: lease lost, stopped replicating", "error", cause)
	if onDemote != nil {
		onDemote(cause)
	}
}

// doYield performs the voluntary release-on-idle handoff. It runs ON the leaseLoop
// goroutine (dispatched from the yieldC select case), so it is serialized with renew,
// follower-tick, and refresh by construction; it additionally holds promoteMu to exclude a
// concurrent TryPromote. On success the instance ends a follower with the tail fully
// shipped and the lock released, without ever firing OnDemote. See INVARIANTS.md #10.
func (db *DB) doYield(ctx context.Context) error {
	db.promoteMu.Lock()
	defer db.promoteMu.Unlock()

	db.mu.Lock()
	if !db.isLeader || db.lease == nil {
		db.mu.Unlock()
		return ErrNotLeader
	}
	lease := db.lease
	db.mu.Unlock()

	// 1. Renew up front for a fresh full-TTL window to complete the yield in, bounded like
	// tryRenew so it cannot outlive the lease. A failure here is before any fence — surface
	// it and stay leader; the loop's next renew demotes if the lease is genuinely gone.
	renewCtx, cancel := context.WithDeadline(ctx, lease.ExpiresAt.Add(-db.leaseTTL/6))
	newLease, err := db.leaser.RenewLease(renewCtx, lease)
	cancel()
	if err != nil {
		return fmt.Errorf("s3lite: yield: up-front renew: %w", err)
	}
	db.mu.Lock()
	db.lease = newLease
	db.mu.Unlock()

	// 2. Fence read-only (the same hard fence demote uses): in-flight transactions cannot
	// commit past this point, so the final sync captures a quiescent tail (#3).
	db.connector.setMode(true)

	// 3. Final sync, bounded by the fresh lease's safe-renew deadline. On failure or a
	// deadline breach the yield aborts atomically (un-fence + stay leader, or demote).
	syncCtx, cancel := context.WithDeadline(ctx, newLease.ExpiresAt.Add(-db.leaseTTL/6))
	syncErr := db.syncAndAssertCaughtUp(syncCtx)
	cancel()
	if syncErr != nil {
		return db.abortYield(newLease, syncErr)
	}

	// 4. Stop replication with a LIVE context — the final push is wanted here (the exact
	// opposite of demote's cancelled-context stop).
	db.mu.Lock()
	_ = db.stopReplicationLocked(ctx)
	// The writer connection closes only after replication has stopped.
	_ = db.closeWriterLocked()
	db.mu.Unlock()

	// 5. Record the clean-shutdown marker at the synced replica position, reusing
	// .cleanshutdown so a restart of this yielded instance resumes for free through the
	// unchanged openDirectNeedsRestore path. Best-effort like Close: a failed marker only
	// costs a re-promote/restart a conservative restore, never a wrong resume. The same
	// probe seeds lastRefreshPos so the first follower-refresh tick is a no-op unless a
	// successor writes. The marker is written only while the lease is still live after
	// the probe: a probe that outlived the lease may report the position of a successor.
	syncedTXID, probeErr := db.latestReplicaTXID(ctx)
	if probeErr != nil {
		db.logger.Warn("s3lite: yield: reading synced replica position failed; a restart/re-promote will restore", "error", probeErr)
		syncedTXID = 0
	} else {
		db.writeCleanMarkerUnderLease(newLease, syncedTXID, "yield")
	}

	// 6. Release the lock last (If-Match delete), after the sync — a successor only takes
	// over once our writes are durable. A steal after our fresh renew shows up here as
	// ErrLeaseNotHeld: the tail is already shipped, so complete cleanly as a follower.
	releaseErr := db.leaser.ReleaseLease(ctx, newLease)

	// 7. Flip to follower. eager stays false (the tail shipped, nothing to recover), so an
	// OnDemandPromotion follower is now passive and will promote only on the write path.
	db.mu.Lock()
	db.isLeader = false
	db.lease = nil
	db.lastRefreshPos = syncedTXID
	db.mu.Unlock()

	if releaseErr != nil && !errors.Is(releaseErr, litestream.ErrLeaseNotHeld) {
		// The tail is durable and the fence is up; the lock will simply expire. Report the
		// release failure but complete the transition, mirroring Close. No OnDemote — this
		// is a relinquishment, not a lost-while-relying-on-it demotion.
		db.logger.Warn("s3lite: yield: releasing the lock failed; it will expire before a successor acquires", "error", releaseErr)
		return fmt.Errorf("s3lite: yield: release: %w", releaseErr)
	}
	db.logger.Info("s3lite: yielded lease; now a follower", "synced_txid", uint64(syncedTXID))
	return nil
}

// writeCleanMarkerUnderLease writes the clean marker at txid, the replica position that a
// probe returned after the final sync. It writes it only when lease is still before its
// safe renewal deadline, ExpiresAt minus LeaseTTL/6. A probe that returns later may have
// outlived the lease, and a successor may have written in the meantime: a marker at that
// position would prove a file without the writes of the successor. So the marker is
// skipped, and the next writer entry restores unless the tenure proof holds.
func (db *DB) writeCleanMarkerUnderLease(lease *litestream.Lease, txid ltx.TXID, op string) {
	if deadline := lease.ExpiresAt.Add(-db.leaseTTL / 6); !time.Now().Before(deadline) {
		db.logger.Warn("s3lite: "+op+": the replica probe outlived the lease; writing no clean-shutdown marker, so a restart/re-promote will restore",
			"deadline", deadline)
		return
	}
	if err := writeCleanShutdown(db.cleanShutdownPath(), txid); err != nil {
		db.logger.Warn("s3lite: "+op+": writing clean-shutdown marker failed; a restart/re-promote will restore", "error", err)
	}
}

// syncAndWaitFunc performs the yield's final durable flush. It is a package var so tests
// can inject a slow, hanging, or failing sync without a real backend, mirroring
// restoreDBFunc / replicaLatestTXIDFunc; in production it is always the litestream DB's own
// SyncAndWait.
var syncAndWaitFunc = func(ctx context.Context, lsDB *litestream.DB) error {
	return lsDB.SyncAndWait(ctx)
}

// syncAndAssertCaughtUp performs the yield's final durable flush and verifies the replica
// tip has reached the local tip. SyncAndWait already blocks until caught up; the position
// check is belt-and-braces (the fence in doYield step 2 makes one sync sufficient) so a
// yield never deletes the lock while the replica trails the acked local state.
func (db *DB) syncAndAssertCaughtUp(ctx context.Context) error {
	db.mu.Lock()
	lsDB := db.lsDB
	db.mu.Unlock()
	if lsDB == nil {
		return errors.New("s3lite: yield: replication store is not running")
	}
	if err := syncAndWaitFunc(ctx, lsDB); err != nil {
		return err
	}
	local, err := lsDB.Pos()
	if err != nil {
		return fmt.Errorf("s3lite: yield: read local position: %w", err)
	}
	var remote ltx.TXID
	if lsDB.Replica != nil {
		remote = lsDB.Replica.Pos().TXID
	}
	if remote < local.TXID {
		return fmt.Errorf("s3lite: yield: replica tip %s trails local %s after final sync", remote, local.TXID)
	}
	return nil
}

// abortYield undoes a yield whose final sync failed or breached the lease deadline. It has
// fenced but not yet released or stopped replication, so the only two clean end states are:
// still the leader (a salvage renew succeeded — un-fence and let the loop resume renewing),
// or fully demoted (the renew failed too — a genuine loss, so fire OnDemote via demote). It
// renews on a fresh background context bounded by the held lease's deadline so a cancelled
// caller ctx cannot force a needless demotion. Never a half-state.
func (db *DB) abortYield(heldLease *litestream.Lease, cause error) error {
	renewCtx, cancel := context.WithDeadline(context.Background(), heldLease.ExpiresAt.Add(-db.leaseTTL/6))
	newLease, rerr := db.leaser.RenewLease(renewCtx, heldLease)
	cancel()
	if rerr != nil {
		db.demote(cause) // genuine loss: stop (cancelled ctx), fence, fire OnDemote
		return fmt.Errorf("s3lite: yield aborted and lease lost, demoted: %w", cause)
	}
	db.mu.Lock()
	db.lease = newLease
	db.mu.Unlock()
	db.connector.setMode(false) // un-fence: writable leader again
	return fmt.Errorf("s3lite: yield aborted, still leader: %w", cause)
}

// followerTick is the background leaseLoop's follower-branch promotion attempt. It
// routes through tryPromoteOnce (the shared, guarded path) and preserves the loop's
// "log and move on" behaviour: a lease still held elsewhere is a silent no-op, and
// errors during shutdown (cancelled ctx) are not logged.
//
// It applies exponential backoff on consecutive real failures (an acquire error, or
// a promote that acquired the lease but could not restore/migrate) so a follower that
// cannot promote — e.g. a broken migration — does not acquire and restore on every
// single tick. A lease merely held elsewhere is a normal no-op and resets the
// backoff. Loop-confined: only leaseLoop calls this.
func (db *DB) followerTick(ctx context.Context) {
	if db.onDemandPassive() {
		return // promotion is on the write path (TryPromote) only; no unshipped tail to recover
	}
	if db.promoteSkip > 0 {
		db.promoteSkip-- // backing off after a recent failure
		return
	}
	promoted, err := db.tryPromoteOnce(ctx)
	switch {
	case promoted:
		db.promoteBackoff = 0
	case err != nil:
		if ctx.Err() == nil {
			db.logger.Warn("s3lite: promotion attempt failed", "error", err)
		}
		db.promoteBackoff++
		db.promoteSkip = promotionSkipTicks(db.promoteBackoff)
	default:
		db.promoteBackoff = 0 // lease held elsewhere — normal, clear any backoff
	}
}

// onDemandPassive reports whether the background loop must NOT promote this follower.
// It is true only when Config.OnDemandPromotion is set AND the instance is not in eager
// recovery — i.e. it holds no unshipped local tail whose fate is unsettled, so promotion
// can safely wait for an explicit TryPromote on the consumer's write path. An eager
// follower (a crashed ex-leader, or one just demoted) keeps background-promoting so a
// crash never silently parks its tail; see initEagerRecovery, demote, becomeLeaderLocked.
func (db *DB) onDemandPassive() bool {
	if !db.cfg.OnDemandPromotion {
		return false
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	return !db.eager
}

// initEagerRecovery seeds the eager-recovery flag for a follower at Open, before the loop
// starts. A follower whose local file was a leased leader here (its tenure sidecar holds
// any content) but carries no clean-shutdown marker is a crashed ex-leader that may hold an
// unshipped tail — it must keep background-promoting under OnDemandPromotion until a writer
// entry settles that tail. A clean marker (a prior clean Close or yield) proves the tail is
// fully shipped, so passivity is safe; a file that was never a leader here has nothing to
// ship. Best-effort reads: an unreadable sidecar errs toward eager (a needless
// background-promote), the same conservative direction as the fork guards.
func (db *DB) initEagerRecovery() {
	if _, led := readTenure(db.leaseGenPath()); !led {
		return // never a leader here → no unshipped-tail obligation
	}
	if _, ok := readCleanShutdown(db.cleanShutdownPath()); ok {
		return // clean marker ⇒ tail fully shipped ⇒ passive is correct
	}
	db.mu.Lock()
	db.eager = true
	db.mu.Unlock()
}

// promotionSkipTicks returns how many loop ticks to skip before the next background
// promotion attempt after `failures` consecutive failures: 1, 2, then capped at 3
// (~one TTL, since the loop ticks at TTL/3). On-demand TryPromote is never throttled.
func promotionSkipTicks(failures int) int {
	const maxSkip = 3
	if failures >= maxSkip {
		return maxSkip
	}
	return 1 << (failures - 1) // failures 1 → 1, 2 → 2
}

// tryPromoteOnce is the single guarded promotion path shared by the background
// leaseLoop and the public TryPromote. It holds promoteMu across the whole
// acquire+restore so concurrent callers cannot both restore and both reach
// becomeLeaderLocked. It returns true when this instance is (or has just become)
// the writer, and false with a nil error when the lease is still held elsewhere.
//
// The entry runs under a keeper from the acquire on, and Close waits for it. The
// context of ctx and the shutdown context of Close both end the acquire and the entry:
// a cancelled caller returns the error of its context, and Close returns ErrClosed.
func (db *DB) tryPromoteOnce(ctx context.Context) (bool, error) {
	if db.IsLeader() { // fast path: no S3 I/O, no lock contention
		return true, nil
	}
	db.promoteMu.Lock()
	defer db.promoteMu.Unlock()
	if db.IsLeader() { // recheck: the loop (or another caller) may have promoted us
		return true, nil
	}
	if !db.beginEntry() { // do not resurrect an instance that is shutting down
		return false, ErrClosed
	}
	defer db.entries.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(db.shutdownCtx, cancel)()

	lease, err := db.leaser.AcquireLease(ctx)
	if err != nil {
		var held *litestream.LeaseExistsError
		if errors.As(err, &held) {
			// Still held by a live writer elsewhere (or by us, if the loop just
			// promoted — covered by the recheck above). Normal no-op.
			return db.IsLeader(), nil
		}
		if db.shutdownCtx.Err() != nil {
			return false, ErrClosed
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, err
	}
	k := db.startLeaseKeeper(ctx, lease)
	if err := db.promote(k); err != nil {
		return false, db.endEntry(k, err)
	}
	return true, nil
}

// beginEntry registers a writer entry of a promotion, so CloseContext waits for it. It
// returns false once Close has begun. Close cancels the shutdown context under entryMu
// before it waits, so an entry registers either before that wait or not at all. It is
// not db.mu: a running entry holds db.mu during its steps, and Close must not wait for
// them before it cancels.
func (db *DB) beginEntry() bool {
	if db.isClosing() {
		return false
	}
	db.entryMu.Lock()
	defer db.entryMu.Unlock()
	if db.shutdownCtx.Err() != nil {
		return false
	}
	db.entries.Add(1)
	return true
}

// isClosing reports whether Close has begun tearing the instance down.
func (db *DB) isClosing() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closed
}

// seedRefreshPos records the replica position that a follower's local file holds, so
// the first refresh fetches exactly what the file lacks. Open calls it once for every
// leased follower, before the loop starts, and passes whether the local file existed
// before Open. Refresh is a synchronous pull with no cadence behind it, so every
// follower needs the seed, not only one with a FollowerRefreshInterval.
//
// The seed comes from the first source that applies:
//   - The position sidecar, for a file that Open restored or that a refresh published.
//   - For a reopened file, the clean marker: a former leader synced to it and wrote
//     nothing after it.
//   - For a reopened file with a tenure sidecar and no marker, the latest replica
//     position. This is a crashed former leader whose file may hold an unshipped tail,
//     and a refresh over an unchanged replica must keep that tail for the next writer
//     entry. A failed probe leaves 0.
//   - Otherwise 0, so the first refresh fetches. Such a file has no proof of its position.
func (db *DB) seedRefreshPos(ctx context.Context, localExisted bool) {
	if db.leaser == nil {
		return
	}
	if pos, ok := readCleanShutdown(db.replicaPosPath()); ok {
		db.lastRefreshPos = pos
		return
	}
	if !localExisted {
		return
	}
	if pos, ok := readCleanShutdown(db.cleanShutdownPath()); ok {
		db.lastRefreshPos = pos
		return
	}
	if _, led := readTenure(db.leaseGenPath()); !led {
		return
	}
	pos, err := db.latestReplicaTXID(ctx)
	if err != nil {
		db.logger.Warn("s3lite: seeding follower refresh position failed; the first refresh fetches", "error", err)
		return
	}
	db.lastRefreshPos = pos
}

// refreshFollowerOnce brings a follower up to the replica's latest committed state
// and swaps it in read-only, so the follower serves near-live reads. It reports
// whether the published state actually advanced. It is a no-op on the writer and when
// the replica has not advanced since the last refresh. It shares promoteMu with
// promotion so a refresh and a promote can never both rebuild the local file at once.
//
// It is the shared body of the leaseLoop's refresh tick and the public Refresh, so
// both paths behave identically down to the logging — which is why it is written to be
// callable from any goroutine rather than relying on loop confinement. Two things
// carried that reliance and now stand on their own: db.lastRefreshPos is documented
// promoteMu-guarded (this function and doYield, its only other writer, both hold it),
// and the closing check below stands in for the loop's own teardown ordering, so a
// caller racing Close cannot rebuild files under an instance that is tearing down.
//
// The refresh is incremental: it advances a private follow file by applying only the
// LTX committed since the follower's position (litestream's own Restore(Follow)
// resume, driven by advanceFollowFileFunc), then publishes a consistent copy of it
// into the live read path. The advance runs outside the connector gate — readers keep
// serving the current snapshot during the S3 fetch+apply — and only the fast local
// copy+rename runs under the gate. Promote and Open remain full rebuilds by design.
func (db *DB) refreshFollowerOnce(ctx context.Context) (bool, error) {
	if db.IsLeader() { // writers own the latest state; never self-refresh
		return false, nil
	}
	db.promoteMu.Lock()
	defer db.promoteMu.Unlock()
	if db.IsLeader() { // recheck: a concurrent promote may have won
		return false, nil
	}
	if db.isClosing() { // do not rebuild files under an instance that is shutting down
		return false, ErrClosed
	}

	pos, err := db.latestReplicaTXID(ctx)
	if err != nil {
		return false, err
	}
	if pos <= db.lastRefreshPos {
		return false, nil // replica unchanged since our last refresh — no advance, no swap
	}

	// Advance the private follow file (no SQLite reader opens it) to the replica's
	// latest by applying only the delta. A failure here leaves the live read file
	// untouched — the follower keeps serving its current state — so we just return.
	reached, err := advanceFollowFileFunc(ctx, db.cfg.replica(), db.cfg.BackupTo, db.followPath(), pos)
	if err != nil {
		return false, err
	}

	swapErr := db.connector.swapFiles(true, func() error { // stays read-only
		return db.publishFollowFile(ctx, db.followPath(), reached)
	})
	if swapErr != nil {
		// The publish is atomic: on failure the live files are untouched, so the
		// follower keeps serving its current state — the swap only bumped the
		// generation, so in-flight connections re-dial against that same state.
		return false, swapErr
	}
	db.lastRefreshPos = reached

	db.mu.Lock()
	onRefresh := db.onRefresh
	db.mu.Unlock()
	db.logger.Info("s3lite: follower refreshed", "txid", reached)
	if onRefresh != nil {
		onRefresh()
	}
	return true, nil
}

// promote turns a follower into the writer: it restores the replica's latest
// state (the previous writer's final sync) and starts replicating. The stable
// *sql.DB is not replaced — the connector re-dials the restored file and drops the
// superseded connections — so callers keep their handle. The handle stays read-only
// until the publication of becomeLeaderLocked.
// Every step runs with the context of the keeper k. On an error the caller ends the
// entry with endEntry, and the instance stays a read-only follower.
func (db *DB) promote(k *leaseKeeper) error {
	ctx, lease := k.ctx, k.lease()
	db.mu.Lock()
	if db.isLeader {
		db.mu.Unlock()
		k.stop()
		return nil
	}
	db.mu.Unlock()

	// Decide whether to restore or promote in place. Provable self-succession (the
	// acquire replaced the lock of the tenure under which this local file was last led,
	// so no other instance acquired the lease since) or a clean-marker resume (a cleanly yielded/closed instance whose
	// replica has not advanced) keeps its local committed tail; anything else restores.
	// See promoteNeedsRestore.
	needRestore := db.promoteNeedsRestore(ctx, lease)

	// Gate connection creation across the (possible) rebuild, so no query observes a
	// half-restored database. The handle stays read-only. The stable *sql.DB is never
	// replaced: superseded follower connections are dropped from the pool once the
	// generation advances, and any handle a caller cached stays valid.
	swapErr := db.connector.swapFiles(true, func() error {
		// The entry writes the local file, so the position sidecar goes first, while the
		// gate still holds back every connection.
		if err := removeSidecar(db.replicaPosPath()); err != nil {
			return err
		}
		if needRestore {
			return db.rebuildLocalFromReplica(ctx)
		}
		// Promote in place: keep the local bytes untouched. becomeLeaderLocked starts
		// litestream on the existing file, which ships the unshipped tail exactly like
		// the unleased crash-restart path.
		return nil
	})
	if swapErr != nil {
		// The rebuild is atomic, so a failed restore left the local files intact:
		// we genuinely remain a read-only follower still serving our current
		// snapshot.
		return swapErr
	}

	db.mu.Lock()
	if db.closed {
		// Close ran while we were restoring; do not bring replication back up.
		db.mu.Unlock()
		return ErrClosed
	}
	if err := db.becomeLeaderLocked(k, needRestore); err != nil {
		db.mu.Unlock() // the handle stayed read-only: a read-only follower remains
		return err
	}
	onPromote := db.onPromote
	generation := db.lease.Generation
	db.mu.Unlock()

	db.logger.Info("s3lite: promoted to writer", "generation", generation)
	if onPromote != nil {
		onPromote()
	}
	return nil
}

// rebuildLocalFromReplica atomically replaces the local database with the
// replica's latest committed state. It restores into a sibling temp path and only
// swaps that into place once the restore has fully succeeded, so a restore that
// fails partway (a network drop, an unreachable replica) leaves the existing local
// files untouched — the caller keeps serving its current state. Both the follower
// refresh and promote use it, so the two paths cannot drift.
//
// It runs inside a connector swap (connection creation is gated), so no query ever
// observes a half-built database.
func (db *DB) rebuildLocalFromReplica(ctx context.Context) error {
	path := db.cfg.LocalPath
	tmp := path + ".restoring"

	// A leftover temp from a crashed prior rebuild must not be mistaken for a fresh
	// restore below, so clear it (and its sidecars) first.
	if err := removeLocalDBFiles(tmp); err != nil {
		return fmt.Errorf("s3lite: rebuild: clear stale temp: %w", err)
	}
	if err := restoreDBFunc(ctx, db.cfg.replica(), db.cfg.BackupTo, tmp, db.logger, db.cfg.OnRestoreProgress); err != nil {
		// Restore failed without touching the live files: keep serving current state.
		return fmt.Errorf("s3lite: rebuild: restore: %w", err)
	}

	// Empty-replica case: restoreDBFunc returns nil without creating tmp when the
	// replica has no data yet (a fresh bucket). Create the empty database at tmp, so
	// a first promote against an empty replica yields a writable empty DB, and take
	// the same replace as a restore. A failure here leaves the live files untouched.
	if _, err := os.Stat(tmp); os.IsNotExist(err) {
		if err := precreateWAL(ctx, tmp); err != nil {
			return fmt.Errorf("s3lite: rebuild: create empty database: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("s3lite: rebuild: stat temp: %w", err)
	}

	// tmp holds the new database. Only now tear down the old files and rename the
	// fresh copy into place. A crash between the remove and the rename leaves no local
	// file, which the next Open restores from the replica — already safe.
	if err := removeLocalDBFiles(path); err != nil {
		return fmt.Errorf("s3lite: rebuild: clear local files: %w", err)
	}
	// Discard litestream's local position state too (#9): the old L0 LTX files under
	// the meta directory belong to the lineage we just replaced, and left in place can
	// resume replication ahead of / diverged from the restored replica. See
	// removeLitestreamMeta and restoreLocalFromReplica (the Open-direct sibling).
	if err := removeLitestreamMeta(path); err != nil {
		return fmt.Errorf("s3lite: rebuild: clear litestream state: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("s3lite: rebuild: rename temp into place: %w", err)
	}
	return precreateWAL(ctx, path)
}

// followPath is the private follow file the incremental refresh keeps current. No
// SQLite reader ever opens it; refreshFollowerOnce publishes copies of it into the
// live read path. It sits beside LocalPath so it shares the filesystem (the publish
// rename must be same-FS atomic) and is cleaned up by removeLocalDBFiles / Close.
func (db *DB) followPath() string { return db.cfg.LocalPath + ".follow" }

// publishFollowFile atomically swaps a snapshot of the (already quiesced) private
// follow file into the live read path. It mirrors rebuildLocalFromReplica's swap tail
// exactly — restore-into-temp becomes copy-into-temp — so the two paths cannot drift,
// and runs inside the connector gate (via refreshFollowerOnce) so no query observes a
// half-copied database. The follow file itself is left in place as the incremental
// base for the next tick.
//
// The position sidecar is never ahead of the local file. So the publish empties it
// before it replaces the file, syncs the directory after the rename, and only then
// records reached, the position of the published copy.
func (db *DB) publishFollowFile(ctx context.Context, followPath string, reached ltx.TXID) error {
	path := db.cfg.LocalPath
	tmp := path + ".restoring"

	// A leftover temp from a crashed prior publish must not be mistaken for a fresh
	// copy, so clear it (and its sidecars) first.
	if err := removeLocalDBFiles(tmp); err != nil {
		return fmt.Errorf("s3lite: publish: clear stale temp: %w", err)
	}
	if err := copyFile(followPath, tmp); err != nil {
		// Copy failed without touching the live files: keep serving current state.
		return fmt.Errorf("s3lite: publish: copy follow file: %w", err)
	}

	// An empty sidecar proves nothing. If the emptying fails, the old position stays,
	// and it is behind the new file, never ahead of it.
	if err := os.Truncate(db.replicaPosPath(), 0); err != nil && !os.IsNotExist(err) {
		db.logger.Warn("s3lite: publish: emptying the replica position failed", "error", err)
	}

	// End the former tenure. The tenure sidecar, the clean marker and the litestream
	// state describe the file that the publish replaces, so they go before it does. From
	// here on the file is a kept copy, and openDirectNeedsRestore proves it by its
	// position sidecar. A failure stops the publish while the live files are untouched.
	if err := removeSidecar(db.leaseGenPath()); err != nil {
		return fmt.Errorf("s3lite: publish: %w", err)
	}
	if err := removeSidecar(db.cleanShutdownPath()); err != nil {
		return fmt.Errorf("s3lite: publish: %w", err)
	}
	if err := removeLitestreamMeta(path); err != nil {
		return fmt.Errorf("s3lite: publish: clear litestream state: %w", err)
	}

	// Copy succeeded. Only now tear down the old files and rename the fresh copy into
	// place. A crash between the remove and the rename leaves no local file, which the
	// next Open restores from the replica — already safe.
	if err := removeLocalDBFiles(path); err != nil {
		return fmt.Errorf("s3lite: publish: clear local files: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("s3lite: publish: rename temp into place: %w", err)
	}
	if err := precreateWAL(ctx, path); err != nil {
		return err
	}

	// Record the position only after the rename is durable. Without a directory sync
	// the sidecar stays empty.
	if err := syncDir(filepath.Dir(path)); err != nil {
		if !errors.Is(err, errDirSyncUnsupported) {
			db.logger.Warn("s3lite: publish: syncing the directory failed; the replica position stays empty", "error", err)
		}
		return nil
	}
	if err := writeCleanShutdown(db.replicaPosPath(), reached); err != nil {
		db.logger.Warn("s3lite: publish: writing the replica position failed", "error", err)
	}
	return nil
}

// copyFile copies src to dst (creating/truncating dst) and fsyncs dst, so the
// published snapshot is durable before it is renamed into place. The follow file is a
// standalone SQLite database — litestream's follow apply writes pages into it directly
// and keeps no separate WAL — so copying the single file yields a complete database.
func copyFile(src, dst string) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := out.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	if _, err = io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}

// releaseQuietly releases a lease we acquired but could not promote onto,
// ignoring the "already gone" cases.
func (db *DB) releaseQuietly(ctx context.Context, lease *litestream.Lease) {
	if err := db.leaser.ReleaseLease(ctx, lease); err != nil &&
		!errors.Is(err, litestream.ErrLeaseNotHeld) {
		db.logger.Warn("s3lite: release lease failed", "error", err)
	}
}

// leaseGenPath is the tenure sidecar. It holds the line "tenure <lock owner>", for the
// lock owner under which the local file was last led. Any content marks a former leader
// of this file. A sidecar of an older build holds a lease generation, a number without
// the word "tenure": it still marks a former leader, but never proves a tenure. The file
// keeps its old name, so a file that an older build led keeps its former-leader state.
// See tenureProofOK and INVARIANTS.md #9.
func (db *DB) leaseGenPath() string { return db.cfg.LocalPath + ".leasegen" }

// tenurePrefix starts the content of a tenure sidecar that this build writes.
const tenurePrefix = "tenure "

// writeTenure durably records the lock owner of the held lease beside the local file. A
// torn or partial write is harmless: readTenure then returns a lock owner that no lock
// holds, or none, so the tenure proof fails and the entry restores.
func writeTenure(path, owner string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(f, "%s%s\n", tenurePrefix, owner); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// readTenure returns the lock owner that the tenure sidecar at path records, and whether
// the sidecar marks a former leader. An absent, unreadable or empty sidecar marks none. A
// legacy sidecar, or any other content without the prefix, marks a former leader and
// returns no lock owner.
func readTenure(path string) (owner string, led bool) {
	data, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(data)) == "" {
		return "", false
	}
	owner, ok := strings.CutPrefix(strings.TrimSuffix(string(data), "\n"), tenurePrefix)
	if !ok {
		return "", true
	}
	return owner, true
}

// tenureProofOK reports whether the lease just acquired replaced the lock of the tenure
// under which the local file was last led. It holds when the leaser reports a replaced
// owner, and that owner equals the lock owner in the tenure sidecar.
//
// The proof is sound because only the holder writes the lock, and a renewal writes the
// lock owner of its acquire again. So the lock owner changes at every acquire, and only
// there. A tenure id is random, so no other acquire writes the same lock owner. When the
// replaced owner equals the sidecar, the last acquire before this one is the one under
// which this file was last led, and no other instance can have written since.
//
// Every case that the proof cannot decide fails it: a leaser without the report, an
// acquire that created the lock, a different owner, and a sidecar without a lock owner,
// such as the legacy one. The callers then try the clean marker proof, and restore.
func (db *DB) tenureProofOK(lease *litestream.Lease) bool {
	recorded, _ := readTenure(db.leaseGenPath())
	if recorded == "" {
		return false
	}
	reporter, ok := db.leaser.(replacedOwnerReporter)
	if !ok {
		db.logger.Info("s3lite: the leaser reports no replaced owner; the tenure proof fails")
		return false
	}
	replaced, existed := reporter.replacedOwner()
	if !existed || replaced != recorded {
		db.logger.Info("s3lite: tenure proof failed; another acquire came between our tenure and this one",
			"recorded_owner", recorded, "replaced_owner", replaced, "replaced_existed", existed, "lock_owner", lease.Owner)
		return false
	}
	return true
}

// promoteNeedsRestore decides whether a promotion must restore the replica over the
// local file (the default) or may promote in place and keep the local committed tail.
// Two proofs let it resume, and both err toward a restore when unproven:
//
//   - The tenure proof: the acquire replaced the lock of the tenure under which the local
//     file was last led, so no other instance acquired the lease (and could have forked
//     the replica) in between. This is the crash-restart path, and it needs no replica
//     probe. See tenureProofOK.
//   - Clean-marker resume: a cleanly yielded or closed instance re-promoting fails the
//     tenure proof whenever its release deleted the lock. When a `.cleanshutdown` marker
//     is present and the replica has not advanced past it, no writer wrote since our
//     clean close or yield, so the local file still equals the replica — resume in place.
//     This is the same proof openDirectNeedsRestore uses (cleanMarkerResumeOK), one
//     replica probe taken only when the tenure proof fails and a marker exists.
//
// A missing tenure sidecar with no marker (a fresh follower's first promotion, or a
// non-leased-origin file) means no proof — restore. See INVARIANTS.md #9.
func (db *DB) promoteNeedsRestore(ctx context.Context, lease *litestream.Lease) bool {
	if db.tenureProofOK(lease) {
		db.logger.Info("s3lite: promoting in place (self-succession); keeping local committed tail",
			"generation", lease.Generation, "lock_owner", lease.Owner)
		return false
	}
	if db.cleanMarkerResumeOK(ctx) {
		return false
	}
	if _, led := readTenure(db.leaseGenPath()); led {
		db.logger.Warn("s3lite: promote will restore; no proof that the local file matches the replica lineage",
			"generation", lease.Generation, "lock_owner", lease.Owner)
	}
	return true
}

// cleanMarkerResumeOK reports whether the clean-shutdown marker proves the local file still
// equals the replica lineage: the marker is present (written only after a clean Close or
// YieldLease fully shipped the tail) and the replica has not advanced past it, so no writer
// wrote since. It is the shared "clean restart / post-yield resume" proof used by both the
// promote path and the Open-direct path. A probe failure or an advanced replica returns
// false (restore) — the conservative direction of #9. No marker means no probe.
func (db *DB) cleanMarkerResumeOK(ctx context.Context) bool {
	marked, ok := readCleanShutdown(db.cleanShutdownPath())
	if !ok {
		return false
	}
	latest, err := db.latestReplicaTXID(ctx)
	switch {
	case err != nil:
		db.logger.Warn("s3lite: will restore; clean-shutdown replica probe failed", "error", err)
		return false
	case latest == marked:
		db.logger.Info("s3lite: resuming in place; replica unchanged since our clean close/yield",
			"txid", uint64(marked))
		return true
	default:
		db.logger.Warn("s3lite: will restore; replica advanced past our clean shutdown (takeover)",
			"clean_txid", uint64(marked), "replica_txid", uint64(latest))
		return false
	}
}

// openDirectNeedsRestore decides whether a leased writer that acquired the lease
// directly at Open (its prior lease had already expired by reopen) must restore the
// replica over its existing local file, or may resume that file in place. It is the
// sibling of promoteNeedsRestore (INVARIANTS.md #9) for the Open path.
//
// Two independent signals prove a resume is safe; both err toward restore when unproven,
// since erring toward restore risks only a wasteful re-download while erring toward
// resume risks shipping a forked lineage (corruption):
//
//   - Self-succession (crashed, no other acquire since): the tenure proof, identical to
//     promoteNeedsRestore. It reads only the report of the acquire, so it recovers an
//     unshipped WAL tail without any replica read and is immune to the local file's
//     "L0 lags the WAL" skew. See tenureProofOK.
//   - Clean restart (cleanly closed, no successor since): a clean Close leaves a marker
//     recording the replica position it finished syncing to. If the marker is present
//     and the replica has not advanced past it, no other writer wrote since our clean
//     close, so the local file still equals the replica — resume for free. This is the
//     common, hot path; without it every clean restart would re-download the database.
//
// Once a returning writer is established (its tenure sidecar marks a former leader),
// anything else — a failed tenure proof (another instance acquired the lease), a
// missing or garbage marker, an advanced replica, or an unreadable replica — restores,
// discarding a possibly-forked local history in favour of the replica lineage.
//
// A local file with no tenure sidecar must prove that it is current before it leads.
// Such a file is a kept copy of a follower, a file that Open just restored, or a file
// from outside. A proof needs the replica position:
//   - A position sidecar equal to the latest replica position resumes in place.
//   - No readable sidecar and an empty replica also resumes: this is a first writer.
//   - Every other case restores, and so does a failed probe. So a file without a tenure
//     sidecar cannot take the lease while the replica is unreachable.
func (db *DB) openDirectNeedsRestore(ctx context.Context, lease *litestream.Lease) bool {
	if _, led := readTenure(db.leaseGenPath()); !led {
		pos, posOK := readCleanShutdown(db.replicaPosPath())
		latest, err := db.latestReplicaTXID(ctx)
		switch {
		case err != nil:
			db.logger.Warn("s3lite: open will restore; replica probe failed for a file with no tenure sidecar", "error", err)
			return true
		case posOK && pos == latest:
			db.logger.Info("s3lite: open resuming in place; the local file holds the latest replica position",
				"txid", uint64(pos))
			return false
		case !posOK && latest == 0:
			db.logger.Info("s3lite: open resuming in place; the replica is empty (first writer)")
			return false
		default:
			db.logger.Warn("s3lite: open will restore; no proof that the local file holds the latest replica position",
				"replica_pos_ok", posOK, "replica_pos", uint64(pos), "replica_txid", uint64(latest))
			return true
		}
	}
	if db.tenureProofOK(lease) {
		db.logger.Info("s3lite: open resuming in place (self-succession); keeping local committed tail",
			"generation", lease.Generation, "lock_owner", lease.Owner)
		return false
	}
	// The tenure proof failed. Fall back to the shared clean-marker proof (a clean restart
	// or a restarted post-yield instance); cleanMarkerResumeOK logs the probe outcome.
	if db.cleanMarkerResumeOK(ctx) {
		return false
	}
	if _, ok := readCleanShutdown(db.cleanShutdownPath()); !ok {
		db.logger.Warn("s3lite: open will restore; no proof the local file matches the replica lineage",
			"generation", lease.Generation, "lock_owner", lease.Owner)
	}
	return true
}

// restoreLocalFromReplica replaces the local database with the replica's latest
// committed state for the Open-direct fork guard. Unlike rebuildLocalFromReplica it runs
// before the connector exists (during Open, prior to becomeLeaderLocked), so it is a
// plain pre-connector file op rather than a swapFiles rebuild.
//
// It restores into a sibling temp path first, so a restore that fails or is cancelled
// during the download leaves the local files untouched. Only then does it clear the
// local files and rename the fresh copy into place. An empty replica (a fresh bucket)
// writes no temp, so the local files are cleared and precreateWAL leaves a clean WAL
// database.
func (db *DB) restoreLocalFromReplica(ctx context.Context) error {
	path := db.cfg.LocalPath
	tmp := path + ".restoring"

	// A leftover temp from a crashed prior restore must not be mistaken for a fresh
	// restore, and restoreDBFunc refuses an existing output path, so clear it first.
	if err := removeLocalDBFiles(tmp); err != nil {
		return fmt.Errorf("s3lite: open restore: clear stale temp: %w", err)
	}
	if err := restoreDBFunc(ctx, db.cfg.replica(), db.cfg.BackupTo, tmp, db.logger, db.cfg.OnRestoreProgress); err != nil {
		// Restore failed without touching the live files.
		return fmt.Errorf("s3lite: open restore: %w", err)
	}
	// A restore that the caller cancelled during the download can still finish its
	// buffered reads and return nil. The live files stay untouched then too.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("s3lite: open restore: %w", err)
	}
	restored, err := fileExists(tmp)
	if err != nil {
		return fmt.Errorf("s3lite: open restore: stat temp: %w", err)
	}

	if err := removeLocalDBFiles(path); err != nil {
		return fmt.Errorf("s3lite: open restore: clear local files: %w", err)
	}
	// Discard litestream's local position state too (#9): a restore replaces this
	// machine's lineage with the replica's, so the old L0 LTX files under the meta
	// directory — the position db.Pos() resumes from — are stale. Left in place they
	// can sit ahead of the restored replica and ship the discarded lineage's tail back
	// over it. See removeLitestreamMeta.
	if err := removeLitestreamMeta(path); err != nil {
		return fmt.Errorf("s3lite: open restore: clear litestream state: %w", err)
	}
	if restored {
		if err := os.Rename(tmp, path); err != nil {
			return fmt.Errorf("s3lite: open restore: rename temp into place: %w", err)
		}
	}
	return precreateWAL(ctx, path)
}

// fileExists reports whether path exists. A missing file is no error.
func fileExists(path string) (bool, error) {
	_, err := os.Stat(path)
	switch {
	case err == nil:
		return true, nil
	case os.IsNotExist(err):
		return false, nil
	default:
		return false, err
	}
}

// cleanShutdownPath is the sidecar a leader writes on a clean Close, recording the
// replica TXID it finished syncing to. A later Open-direct acquire uses it to prove a
// clean restart (the replica has not advanced since) and resume in place instead of
// re-downloading the whole database. See openDirectNeedsRestore and INVARIANTS.md #9.
func (db *DB) cleanShutdownPath() string { return db.cfg.LocalPath + ".cleanshutdown" }

// replicaPosPath is the position sidecar of a follower's local file. It holds one TXID
// of the BackupTo replica, in the format of the clean-shutdown marker. It proves that
// the replica produced the local file, that the file holds every transaction up to that
// TXID, and that no local write followed. An absent or unreadable sidecar proves
// nothing. Open writes it after a restore from BackupTo, a refresh writes it after a
// publish, and every writable open removes it. See INVARIANTS.md #6 and #9.
func (db *DB) replicaPosPath() string { return db.cfg.LocalPath + ".replicapos" }

// removeSidecar removes a proof sidecar at path: the position sidecar, the tenure
// sidecar or the clean marker. It first empties the sidecar and syncs it, so a power
// loss cannot bring back a proof that no longer holds. Each of the three reads an empty
// file as no proof. A missing sidecar is no error.
func removeSidecar(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("s3lite: empty %s: %w", filepath.Base(path), err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("s3lite: sync %s: %w", filepath.Base(path), err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("s3lite: close %s: %w", filepath.Base(path), err)
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("s3lite: remove %s: %w", filepath.Base(path), err)
	}
	return nil
}

// errDirSyncUnsupported reports a platform that cannot sync a directory.
var errDirSyncUnsupported = errors.New("s3lite: this platform cannot sync a directory")

// syncDirFunc syncs the directory of the local file before a writer entry records its
// tenure. It is a package var so tests can fail that sync; in production it is always
// syncDir.
var syncDirFunc = syncDir

// writeCleanShutdown durably records the replica TXID a clean Close synced to. A torn or
// partial write is harmless: readCleanShutdown treats an unparseable value as absent,
// which forces a conservative restore on the next open rather than a wrong resume.
func writeCleanShutdown(path string, txid ltx.TXID) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(f, "%d\n", uint64(txid)); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// readCleanShutdown returns the recorded clean-shutdown replica TXID and true, or
// (0, false) when the marker is absent or unparseable. Either way, false means "no proof
// of a clean restart" → restore.
func readCleanShutdown(path string) (ltx.TXID, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, false
	}
	return ltx.TXID(v), true
}

// removeLocalDBFiles deletes the SQLite file and its litestream sidecars so a
// restore can write a fresh copy. Missing files are not an error. It deliberately
// leaves litestream's meta directory alone — restore paths that discard the local
// lineage clear that separately via removeLitestreamMeta, while resume paths keep it.
func removeLocalDBFiles(path string) error {
	for _, p := range []string{path, path + "-wal", path + "-shm", path + "-txid"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// litestreamMetaPath returns litestream's per-database meta directory beside path,
// where it keeps the L0 LTX files that encode the local replication position. It
// mirrors litestream.NewDB's derivation exactly (filepath.Split then
// "."+file+MetaDirSuffix), reusing litestream's own constant so the two never drift.
func litestreamMetaPath(path string) string {
	dir, file := filepath.Split(path)
	return filepath.Join(dir, "."+file+litestream.MetaDirSuffix)
}

// removeLitestreamMeta deletes litestream's meta directory for path, discarding the
// recorded local replication position (the L0 LTX files db.Pos() resumes from).
//
// Only the restore paths and a follower's publish call it, and only because they discard
// this machine's local lineage in favour of the replica's. Left in place, that stale position can sit ahead
// of the restored replica; litestream's next writer would then ship the discarded
// lineage's tail back over the replica (litestream currently masks this by
// re-snapshotting when its verify sees the WAL no longer matches the stale L0, but that
// masking is a heuristic we must not depend on — see INVARIANTS.md #9).
//
// Resume paths (self-succession, clean restart) must NOT call it: there the meta dir IS
// the position that makes the kept local tail ship. os.RemoveAll treats a missing
// directory as success.
func removeLitestreamMeta(path string) error {
	return os.RemoveAll(litestreamMetaPath(path))
}

// canceledContext returns an already-cancelled context, used to stop the store
// without a final network sync.
func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}
