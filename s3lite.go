// Package s3lite provides S3-backed embedded SQLite for serverless containers.
// It wraps litestream for continuous replication and a CGO-free SQLite driver.
package s3lite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/atmin/s3lite/internal/litestream"
	"github.com/superfly/ltx"
	_ "modernc.org/sqlite"
)

// LeaseExistsError is the error of Open for RoleWriter when another instance holds
// the lease. Owner names the holder, and ExpiresAt is the end of its lease unless
// the holder renews it. Find it with errors.As.
type LeaseExistsError = litestream.LeaseExistsError

// Lease is the lease on lock.json that a writer holds: its generation, its owner
// and its expiry time.
type Lease = litestream.Lease

// ErrLeaseNotHeld is wrapped by the error of a writer entry whose lease renewal
// failed, in Open and in a promotion, in every role. Find it with errors.Is.
var ErrLeaseNotHeld = litestream.ErrLeaseNotHeld

// Config holds the options for Open.
type Config struct {
	// LocalPath is the on-disk path for the SQLite file. Required. It may not
	// contain '#', '?' or '%': SQLite reads all three as URI syntax inside a
	// filename, so such a path would not open the file it names, and Open refuses
	// it rather than escaping it (INVARIANTS.md #13).
	LocalPath string

	// RestoreFrom is a replica URL (file:// or s3://) to restore from on startup
	// when LocalPath does not yet exist. Ignored if LocalPath already exists.
	// Safe to set on first deploy — an empty replica is not an error.
	RestoreFrom string

	// BackupTo is a replica URL (file:// or s3://) to replicate to continuously.
	// Omit to run without replication.
	BackupTo string

	// Migrations are SQL strings executed in order on every Open. Each must be
	// idempotent (e.g. CREATE TABLE IF NOT EXISTS) — there is no version table.
	Migrations []string

	// Synchronous sets PRAGMA synchronous on every writer connection: "OFF",
	// "NORMAL", "FULL", or "EXTRA" (case-insensitive). Empty means "NORMAL",
	// the default documented in the README's durability note: WAL keeps the
	// local file crash-consistent either way, and the un-fsynced WAL tail
	// NORMAL can lose on a hard crash is already within the replication
	// window. Set "FULL" when the application's own contract makes a commit
	// mean fsynced-to-local-disk (e.g. a server whose reply promises stable
	// storage) — that closes the local-crash window; the replication window
	// to the bucket remains. Followers are unaffected: their connections are
	// query_only and never write.
	Synchronous string

	// TxLock sets how transactions opened through database/sql (Begin,
	// BeginTx) start on writer connections: "deferred" (SQLite's default),
	// "immediate", or "exclusive" (case-insensitive) — the driver's _txlock
	// DSN parameter. A writer whose every transaction mutates wants
	// "immediate": the write lock is taken at BEGIN, so contention surfaces
	// as a busy_timeout wait up front instead of SQLITE_BUSY at the first
	// write inside the transaction. Followers are unaffected.
	TxLock string

	// S3 configures s3:// replicas. Applies to both RestoreFrom and BackupTo.
	// Empty fields fall back to the AWS SDK's default credential and region chain
	// (env vars, ~/.aws/config, IAM roles). Set Endpoint for MinIO or other
	// S3-compatible providers — path-style addressing is enabled automatically.
	S3 S3Config

	// Logger receives s3lite's own lifecycle events (promote/demote/restore) at
	// their natural levels — including the start and completion of every restore,
	// with its elapsed time, so the cold restore inside Open is observable rather
	// than an unexplained pause. litestream's internal logger is derived from this but
	// gated to WARN+, so its per-interval "replica sync" INFO chatter is dropped
	// while real replication problems still surface. When nil, a WARN+ stderr
	// logger is used. Set to slog.Default() to mirror the host application.
	Logger *slog.Logger

	// OnRestoreProgress, when non-nil, is called while a whole-database restore
	// downloads, with the bytes fetched so far and the total the restore plan will
	// fetch — LTX bytes on the replica, not the size of the restored database. It
	// fires on every path that pulls the whole database down: Open's cold restore,
	// the Open-direct fork guard, and a takeover promotion's rebuild. (A follower's
	// incremental refresh applies deltas to a private follow file instead and
	// reports nothing.) It is a Config field rather than a method because Open's
	// restore runs before the handle exists, and that is the restore that matters
	// most.
	//
	// It answers what the restore log lines cannot. A percentage for a human
	// waiting on a cold multi-GB start — and, because a wedged range read freezes
	// the byte count while a slow link keeps it moving, the difference between a
	// stalled restore and a merely slow one, which no deadline can tell apart
	// without also killing slow-but-healthy restores.
	//
	// The first call reports (0, total) as soon as the plan is known, applied never
	// regresses within a plan, and the last call of a successful restore is (total,
	// total). A compaction can delete a file of the plan while the restore reads it.
	// The restore then starts again with a new plan, and the callback reports (0,
	// total) of the new plan and counts again from zero. Calls are serialized, so the
	// callback needs no locking of its own — but it runs inline with the download,
	// once per read chunk, so it must be cheap: sample it, do not redraw or log per
	// call. A restore with nothing to fetch (an empty replica) never calls it at all.
	//
	// It relies on ledger row 3 of the copy of litestream; see
	// docs/litestream-vendor.md.
	OnRestoreProgress func(applied, total int64)

	// ShutdownSyncTimeout bounds the final durable flush performed by Close on a
	// replicated DB. Close blocks up to this long waiting for the replica to
	// catch up before it gives up (returning an error) rather than hanging on an
	// unreachable replica. When zero, DefaultShutdownSyncTimeout (30s) is used.
	// Ignored when BackupTo is empty. CloseContext ignores this in favour of the
	// caller-supplied context deadline.
	ShutdownSyncTimeout time.Duration

	// Role selects how an instance coordinates single-writer access. Coordination
	// needs the object store's atomic conditional write, so it applies only to an
	// s3:// BackupTo — where the lease lives at "<BackupTo path>/lock.json" and is
	// mandatory: an s3-replicated DB is always leased, never an uncoordinated
	// writer. Without an s3:// BackupTo (empty, or a file:// replica) there is no
	// shared WAL to coordinate on, so the instance is simply the sole writer and
	// Role is moot.
	//
	//   RoleAuto     — try to acquire; become writer on success, follower on
	//                  contention. The default, and the mode a serverless consumer
	//                  wants. With no s3:// BackupTo it degrades to the sole writer.
	//   RoleWriter   — acquire the lease or fail Open with *LeaseExistsError.
	//   RoleFollower — never replicate; open read-only and serve the restored
	//                  snapshot; promote to writer if the lease becomes free.
	//
	// RoleWriter and RoleFollower demand a lease, so Open fails if BackupTo is not
	// s3://. litestream requires exactly one writer per replica; the lease enforces
	// that by protocol so N instances run safely as one writer + many followers.
	Role Role

	// LeaseTTL is the lease duration for leased instances. The holder renews at
	// TTL/3; a holder that cannot renew stops replicating before the TTL lets anyone
	// else acquire, so two writers never overlap. When zero, DefaultLeaseTTL (30s)
	// is used. Ignored without an s3:// BackupTo.
	LeaseTTL time.Duration

	// Owner is the base of the lock owner, the owner id that the lock file records for
	// diagnostics. Each acquire records "<Owner>#<tenure id>", with a new tenure id of
	// 16 random bytes in hex, and its renewals keep it. When empty, the base is
	// hostname:pid, or an opaque random id when EncryptionKey is set. Ignored without
	// an s3:// BackupTo.
	Owner string

	// FollowerRefreshInterval, when > 0, makes a follower periodically catch up to the
	// leader's latest committed state from BackupTo and serve it read-only, giving
	// near-live reads with staleness bounded by roughly this interval plus the
	// leader's replication lag. The catch-up is incremental — it fetches and applies
	// only the LTX committed since the follower's position, not a full snapshot each
	// tick — so it stays cheap even for a large database on a short interval. When 0
	// (the default) a follower serves the snapshot it restored at Open and refreshes
	// only on promotion — bit-identical to prior behaviour. Ignored without an s3://
	// BackupTo (nothing to follow) and while this instance is the writer. Best-effort:
	// a failed refresh is logged and the follower keeps serving its current state. A
	// refresh that lands new data swaps the local file underneath the stable handle, so
	// an in-flight read spanning the swap may see a rare, retryable error; ticks that
	// find nothing new do no swap.
	FollowerRefreshInterval time.Duration

	// EncryptionKey, when non-empty, encrypts every LTX object written under
	// BackupTo with the caller's 32-byte key, so the bucket operator — or anyone
	// who obtains read credentials — holds only ciphertext. Reads require the same
	// key; a wrong or absent key is a clean typed error (ErrKeyMismatch,
	// ErrReplicaEncrypted), never data and never a corrupt-looking database. Empty
	// (the default) writes plaintext, byte-identical to a build without this
	// feature: no wrapper is installed at all.
	//
	// What it does not hide: object names encode the compaction level and TXID
	// range, object sizes are visible (so database size and write volume are),
	// object timestamps are in the metadata litestream already writes, and
	// lock.json stays plaintext — though with a key set an empty Owner defaults to
	// an opaque random id instead of the hostname. Local state (LocalPath, the
	// position directory, staging temp files) is out of scope and rests on the
	// host's disk encryption. See the README's client-side-encryption section.
	//
	// Key rotation is deliberately not supported: s3lite is a single-key
	// primitive. Each object is sealed under a key derived from its own random
	// salt, so an in-place rotation would be a full rewrite of the replica. A
	// consumer that wants cheap rotation should wrap its own data key above s3lite
	// and keep the master here.
	EncryptionKey []byte

	// RequireEncrypted refuses to read a plaintext object from an encrypted
	// replica. Leave it false while a previously-plaintext replica still holds
	// pre-key objects — they keep restoring while retention ages them out. Set it
	// once every live object is encrypted: that closes the downgrade path where
	// anyone with bucket *write* access substitutes a crafted plaintext LTX file
	// for an encrypted one. Requires EncryptionKey.
	RequireEncrypted bool

	// OnDemandPromotion, when true, makes a follower promote only via an explicit
	// TryPromote (the consumer's write path) rather than greedily in the background. It
	// exists to pair with YieldLease: a bare yield is self-defeating without it, since the
	// yielder's own background loop (or an idle peer's) would re-acquire the just-freed
	// lock within a tick and ping-pong restores. With it set, the lock is held only while a
	// writer is actively writing; between bursts it is free and whoever writes next acquires
	// instantly through TryPromote.
	//
	// Open's direct acquire is unchanged — bootstrap (first-writer schema creation) and an
	// expired-crash re-entry still acquire at Open — at the cost of one harmless
	// acquire-then-idle cycle per boot when the lock is free. The one exception to passivity
	// is eager recovery: an instance that may hold an unshipped local tail (a follower that
	// finds it was a crashed ex-leader here, or one that was just demoted) keeps
	// background-promoting until a writer entry ships or discards that tail, so on-demand
	// mode never turns a crash into silent data loss. A cleanly yielded/closed instance has
	// its tail provably shipped, so it stays passive. Ignored without an s3:// BackupTo.
	OnDemandPromotion bool
}

// Role selects how an instance coordinates single-writer access to an s3://
// replica. It has no effect without one — an unreplicated or file:// DB is always
// the sole writer, since there is no shared WAL to coordinate on.
type Role int

const (
	// RoleAuto acquires the lease if free (writer) or falls back to follower. The
	// default; with no s3:// BackupTo it is simply the sole writer.
	RoleAuto Role = iota
	// RoleWriter requires acquiring the lease; Open fails if it is already held.
	RoleWriter
	// RoleFollower never replicates; it serves the restored snapshot read-only and
	// promotes itself to writer if the lease becomes available.
	RoleFollower
)

func (r Role) String() string {
	switch r {
	case RoleAuto:
		return "RoleAuto"
	case RoleWriter:
		return "RoleWriter"
	case RoleFollower:
		return "RoleFollower"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// DefaultShutdownSyncTimeout is the flush deadline Close uses when
// Config.ShutdownSyncTimeout is zero.
const DefaultShutdownSyncTimeout = 30 * time.Second

// DefaultLeaseTTL is the lease duration used when Config.LeaseTTL is zero.
// It matches litestream's s3.DefaultLeaseTTL.
const DefaultLeaseTTL = 30 * time.Second

// ErrClosed is returned by TryPromote when the instance is closing, so a
// promotion racing Close cannot resurrect a torn-down instance.
var ErrClosed = errors.New("s3lite: instance is closed")

// ErrNotLeader is returned by YieldLease when the instance is not the lease holder —
// a follower, an already-yielded instance (double yield), or an unleased sole writer
// (which has no lease to yield). Only a live leader can voluntarily hand off.
var ErrNotLeader = errors.New("s3lite: not the lease holder")

// S3Config holds S3 connection settings. Callers are responsible for sourcing
// these values (e.g. from environment variables).
type S3Config struct {
	Region          string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
}

// DB wraps *sql.DB with optional litestream replication.
// All *sql.DB methods are available directly via embedding.
//
// The embedded *sql.DB is stable for the whole life of the instance: it is
// created once and never reassigned, even across lease promote/demote. Callers
// may take it once (database := db.DB), hand it to repositories, and keep using
// it — connections are transparently re-dialed against the current local file in
// the current mode (writable as leader, read-only as follower). Use IsLeader or
// OnPromote/OnDemote only to make decisions about role; you never need them to
// keep a handle valid. A follower's handle rejects writes (query_only), so gate
// write paths on IsLeader if you serve traffic before promotion.
//
// Fencing caveats for a misbehaving consumer:
//   - A follower can escape read-only mode with PRAGMA query_only=0 and write to its
//     local file. Such writes never replicate and are destroyed by the next
//     restore/refresh — do not do this.
//   - Demote fences the cached handle, including in-flight transactions and writes on
//     a checked-out *sql.Conn. One residual hole is not closed: a *sql.Stmt prepared
//     and then executed on a connection that was already checked out before the demote
//     bypasses the driver-level write fence. Prepared-statement writes should still be
//     gated on IsLeader.
type DB struct {
	*sql.DB
	connector *stableConnector
	lsDB      *litestream.DB
	store     *litestream.Store

	// writerDB is the pool of the writer connection, with exactly one connection, and
	// writer is that connection. A writer entry opens it after replication has started,
	// and runs the migrations on it. It stays open while the instance writes, so the file
	// stays open even when the public pool closes every connection: SQLite runs a
	// checkpoint at the last close of a file, and litestream can skip frames after a
	// checkpoint that it did not start. It closes only after replication has stopped.
	// No caller sees it. Guarded by mu.
	writerDB *sql.DB
	writer   *sql.Conn

	// lastSyncAt carries the replica's last successful sync across lease
	// handoffs. A promote builds a fresh litestream DB whose own
	// LastSuccessfulSyncAt starts at zero, so ReplicationStatus floors on this
	// (updated at demote) — else a writer that just re-promoted reads as
	// never-synced though its replica is caught up. Guarded by mu.
	lastSyncAt          time.Time
	shutdownSyncTimeout time.Duration

	// Fields below support leased instances and are unused without an s3:// BackupTo.
	cfg      Config
	logger   *slog.Logger
	role     Role
	leaseTTL time.Duration
	leaser   litestream.Leaser

	// mu guards the lifecycle fields below and serialises role transitions. The
	// embedded *sql.DB itself is stable once Open returns — it is created exactly
	// once (via stableConnector) and never reassigned — so callers may cache and
	// use it across promote/demote without locking.
	mu       sync.Mutex
	lease    *litestream.Lease
	isLeader bool
	closed   bool // set by Close under mu; blocks a late promotion from resurrecting a torn-down instance
	// eager marks a follower that may hold an unshipped local tail (a crashed ex-leader, or
	// one just demoted) and so must keep background-promoting even under OnDemandPromotion,
	// until a writer entry settles the tail. Set at Open (initEagerRecovery) and by demote;
	// cleared by becomeLeaderLocked. Guarded by mu — read on the loop, written on the loop
	// and (via becomeLeaderLocked) on a TryPromote caller. See onDemandPassive.
	eager bool

	// promoteOutcome records how this instance most recently entered the writer role
	// (restored vs resumed in place); see LastPromoteOutcome. promoteOutcomeValid gates
	// it — false until the first writer entry, so a follower that has never promoted
	// reports "no outcome" rather than a misleading zero value.
	promoteOutcome      PromoteOutcome
	promoteOutcomeValid bool

	// promoteMu serialises promotion attempts (the background leaseLoop and every
	// TryPromote caller) across the whole acquire+restore, so at most one runs at a
	// time. It is deliberately separate from mu: the restore is slow and must not
	// block IsLeader / Generation / tryRenew for its duration.
	promoteMu sync.Mutex

	onPromote func()
	onDemote  func(error)
	onRefresh func()

	// lastRefreshPos is the replica TXID the follower last restored to. It gates
	// no-op follower refreshes (skip the swap when the replica has not advanced).
	// Guarded by promoteMu — every refresh and promotion path already holds it across
	// the whole rebuild, which is what lets the exported Refresh reach this off the
	// leaseLoop goroutine. Seeded at Open, before the loop starts.
	lastRefreshPos ltx.TXID

	// probe is the replica client the latest-TXID probe reuses across calls (see
	// probeClient): built on first use, never replaced, and separate from the writer's
	// replication client. probeMu is its own lock because building it does network I/O
	// (region lookup, credential resolution) and must not block mu.
	probeMu sync.Mutex
	probe   litestream.ReplicaClient

	// promoteBackoff / promoteSkip throttle the background loop's promotion attempts
	// after consecutive failures (e.g. a follower with a broken migration), so it does
	// not acquire+restore on every tick. Loop-confined: only leaseLoop touches them.
	promoteBackoff int
	promoteSkip    int

	loopCancel context.CancelFunc
	wg         sync.WaitGroup

	// shutdownCtx ends a running writer entry of a promotion, also one that waits for
	// its acquire. CloseContext cancels it under entryMu first, and then waits for
	// entries, which counts the running entries of promotions (see beginEntry).
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
	entryMu        sync.Mutex
	entries        sync.WaitGroup

	// yieldC hands a YieldLease call to the leaseLoop goroutine to execute (so a yield is
	// serialized with renew/promote/refresh by construction); loopDone is closed when that
	// goroutine exits, so a yield enqueued as the loop tears down does not block forever.
	// Both are created in startLeaseLoop and are nil for an unleased sole writer.
	yieldC   chan yieldRequest
	loopDone chan struct{}
}

// Open opens or creates a SQLite database at cfg.LocalPath.
//
// Without an s3:// BackupTo the instance is the sole writer:
//  1. If RestoreFrom is set and LocalPath does not exist, restore from replica.
//  2. Start litestream replication if BackupTo is set (a file:// replica).
//  3. Open the SQLite connection and apply WAL pragmas.
//  4. Run Migrations in order.
//
// With an s3:// BackupTo the instance first coordinates via the lease (see
// Config.Role): a writer replicates and runs Migrations as above; a follower opens
// read-only, skips replication and Migrations, and serves the restored snapshot.
// Open returns *LeaseExistsError for RoleWriter when the lease is held. A writer
// entry renews its lease from the acquire on. When that renewal fails, Open returns
// an error that wraps ErrLeaseNotHeld, in every role.
//
// Call Close when done to flush replication, release the lease, and free
// resources.
func Open(ctx context.Context, cfg Config) (*DB, error) {
	if cfg.LocalPath == "" {
		return nil, errors.New("s3lite: LocalPath is required")
	}
	if err := checkLocalPath(cfg.LocalPath); err != nil {
		return nil, err
	}
	// Normalize the connection pragmas up front so a typo fails Open loudly
	// instead of silently producing a broken DSN on the first connection.
	var err error
	if cfg.Synchronous, err = normalizeChoice("Synchronous", cfg.Synchronous,
		strings.ToUpper, "OFF", "NORMAL", "FULL", "EXTRA"); err != nil {
		return nil, err
	}
	if cfg.TxLock, err = normalizeChoice("TxLock", cfg.TxLock,
		strings.ToLower, "deferred", "immediate", "exclusive"); err != nil {
		return nil, err
	}
	if err := validateEncryptionKey(cfg.EncryptionKey); err != nil {
		return nil, err
	}
	if cfg.RequireEncrypted && len(cfg.EncryptionKey) == 0 {
		return nil, errors.New("s3lite: RequireEncrypted needs an EncryptionKey")
	}
	// An encrypted replica should not publish machine names. lock.json is not on the
	// replica-client path (it is litestream's own leaser) and stays plaintext, so fix
	// the one thing in it that is not coordination state: default the owner to an
	// opaque per-instance id rather than the hostname. Unencrypted consumers keep the
	// diagnostic hostname they have today.
	if len(cfg.EncryptionKey) > 0 && cfg.Owner == "" {
		if cfg.Owner, err = opaqueOwnerID(); err != nil {
			return nil, err
		}
	}

	if err := os.MkdirAll(filepath.Dir(cfg.LocalPath), 0o755); err != nil {
		return nil, err
	}

	shutdownSyncTimeout := cfg.ShutdownSyncTimeout
	if shutdownSyncTimeout <= 0 {
		shutdownSyncTimeout = DefaultShutdownSyncTimeout
	}
	leaseTTL := cfg.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	db := &DB{
		cfg:                 cfg,
		logger:              logger,
		role:                cfg.Role,
		leaseTTL:            leaseTTL,
		shutdownSyncTimeout: shutdownSyncTimeout,
		shutdownCtx:         shutdownCtx,
		shutdownCancel:      shutdownCancel,
	}

	// Coordination (the lease) needs the object store's atomic conditional write,
	// which only an s3:// BackupTo provides. Build the leaser when a replica is
	// configured; the leaser builder rejects a non-s3 replica, in which case
	// RoleAuto falls back to the sole writer while RoleWriter/RoleFollower — which
	// demand a lease — surface the error. An s3:// replica therefore always leases:
	// there is no uncoordinated-writer-to-a-shared-WAL mode.
	if cfg.BackupTo != "" {
		leaser, err := newLeaserFunc(ctx, cfg.S3, cfg.BackupTo, leaseTTL, cfg.Owner, logger)
		switch {
		case err == nil:
			db.leaser = leaser
		case errors.Is(err, errNonS3Backup) && db.role == RoleAuto:
			// A non-s3 replica cannot be leased; RoleAuto is simply its sole writer.
		default:
			return nil, err
		}
	}
	leased := db.leaser != nil

	// Whether the local file already existed at Open, captured before the
	// restore-if-missing and precreateWAL blocks below (both can create it). A follower
	// seeds its refresh position from it (seedRefreshPos), and a writer entry reports it
	// (LastPromoteOutcome).
	_, statErr := os.Stat(cfg.LocalPath)
	localExisted := statErr == nil

	// Leased instances restore from the shared replica (BackupTo) when no explicit
	// RestoreFrom is given — that replica is the source of truth for the group.
	restoreFrom := cfg.RestoreFrom
	if leased && restoreFrom == "" {
		restoreFrom = cfg.BackupTo
	}
	if restoreFrom != "" {
		if _, err := os.Stat(cfg.LocalPath); os.IsNotExist(err) {
			// A position sidecar beside a missing file belongs to a file that is gone.
			if err := removeSidecar(db.replicaPosPath()); err != nil {
				return nil, err
			}
			// A restore from the followed replica records the position that the restored
			// file holds. The probe runs first, so the file holds at least that position.
			var pos ltx.TXID
			posOK := false
			if leased && restoreFrom == cfg.BackupTo {
				var perr error
				if pos, perr = db.latestReplicaTXID(ctx); perr != nil {
					db.logger.Warn("s3lite: probing the replica before the restore failed; the restored file gets no replica position", "error", perr)
				} else {
					posOK = true
				}
			}
			// The restore goes to a sibling temp path that is renamed into place only after
			// the download, as at every other restore. A leftover temp from a crashed prior
			// restore must not be mistaken for a fresh one, so it is cleared first.
			tmp := cfg.LocalPath + ".restoring"
			if err := removeLocalDBFiles(tmp); err != nil {
				return nil, fmt.Errorf("s3lite: restore: clear stale temp: %w", err)
			}
			if err := restoreDB(ctx, cfg.replica(), restoreFrom, tmp, db.logger, cfg.OnRestoreProgress); err != nil {
				return nil, err
			}
			// An empty replica writes no temp, and precreateWAL below creates the database.
			restored, err := fileExists(tmp)
			if err != nil {
				return nil, fmt.Errorf("s3lite: restore: stat temp: %w", err)
			}
			if restored {
				if err := os.Rename(tmp, cfg.LocalPath); err != nil {
					return nil, fmt.Errorf("s3lite: restore: rename temp into place: %w", err)
				}
			}
			if posOK {
				if err := writeCleanShutdown(db.replicaPosPath(), pos); err != nil {
					db.logger.Warn("s3lite: writing the replica position failed", "error", err)
				}
			}
		}
	}

	if err := precreateWAL(ctx, cfg.LocalPath); err != nil {
		return nil, err
	}

	// No lease to coordinate on: sole writer, replicating to a file:// BackupTo if set.
	if !leased {
		if cfg.BackupTo != "" {
			if err := db.startReplicationLocked(ctx); err != nil {
				return nil, err
			}
		}
		if err := db.openWriterLocked(ctx); err != nil {
			db.closeReplication(ctx)
			_ = db.closeWriterLocked()
			return nil, err
		}
		// The handle turns writable only after the migrations.
		db.isLeader = true
		db.connector.setMode(false)
		// A sole writer can never be taken over, so a resumed local file was not rewound;
		// only a first-ever entry with no prior local file reads as restored (the same
		// conservative default as the leased paths). Generation 0 — there is no lease.
		db.promoteOutcome = PromoteOutcome{Restored: !localExisted, Generation: 0}
		db.promoteOutcomeValid = true
		return db, nil
	}

	// s3:// BackupTo: coordinate single-writer access via the lease.
	switch db.role {
	case RoleWriter, RoleAuto:
		lease, err := db.leaser.AcquireLease(ctx)
		if err != nil {
			var held *litestream.LeaseExistsError
			if db.role == RoleAuto && errors.As(err, &held) {
				if oerr := db.openFollowerLocked(ctx); oerr != nil {
					return nil, oerr
				}
				db.initEagerRecovery()
				db.seedRefreshPos(ctx, localExisted)
				db.startLeaseLoop()
				return db, nil
			}
			return nil, err // RoleWriter: surface LeaseExistsError; both: surface others
		}
		// Open-direct fork guard: acquiring here (the prior lease had already expired)
		// would otherwise resume the local file unconditionally. If a successor could have
		// taken over and forked the replica lineage since our tenure, or a peer wrote after
		// the restore above, restore over the local file before becoming leader; a proven
		// file resumes in place. See openDirectNeedsRestore and INVARIANTS.md #9.
		//
		// A first-ever writer entry (no prior local file — restored from the shared
		// replica above, or freshly created) reads as restored, erring the same
		// conservative direction as the guard: the local bytes are the replica lineage,
		// not a resumed tail. See LastPromoteOutcome.
		//
		// A keeper renews the lease from here until the handoff, so a slow restore, a slow
		// start of replication or a slow migration cannot outlive LeaseTTL. A lost lease
		// fails Open in every role, with an error that wraps ErrLeaseNotHeld.
		k := db.startLeaseKeeper(ctx, lease)
		restored := !localExisted
		if db.openDirectNeedsRestore(k.ctx, lease) {
			if err := db.restoreLocalFromReplica(k.ctx); err != nil {
				return nil, db.endEntry(k, err)
			}
			restored = true
		}
		db.mu.Lock()
		err = db.becomeLeaderLocked(k, restored)
		db.mu.Unlock()
		if err != nil {
			// The entry may have opened the handle. Open returns no instance, so close it.
			if db.DB != nil {
				_ = db.DB.Close()
			}
			return nil, db.endEntry(k, err)
		}
		db.startLeaseLoop()
		return db, nil

	case RoleFollower:
		if err := db.openFollowerLocked(ctx); err != nil {
			return nil, err
		}
		db.initEagerRecovery()
		db.seedRefreshPos(ctx, localExisted)
		db.startLeaseLoop()
		return db, nil

	default:
		return nil, fmt.Errorf("s3lite: unknown %s", db.role)
	}
}

// normalizeChoice validates a case-insensitive Config choice against its valid
// set, returning the canonical form (empty stays empty — the field's default).
func normalizeChoice(field, value string, canon func(string) string, valid ...string) (string, error) {
	if value == "" {
		return "", nil
	}
	v := canon(value)
	for _, ok := range valid {
		if v == ok {
			return v, nil
		}
	}
	return "", fmt.Errorf("s3lite: invalid %s %q (valid: %s)", field, value, strings.Join(valid, ", "))
}

// precreateWAL creates the database in WAL mode when it does not yet exist, so
// litestream starts on an existing WAL-mode file. Without this, litestream would
// start on a non-WAL database and the app's PRAGMA journal_mode=WAL would switch
// the journal mode underneath it, causing locking protocol errors.
func precreateWAL(ctx context.Context, path string) error {
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		return err // nil if it exists, or a real stat error
	}
	tmpDB, err := sql.Open("sqlite", path)
	if err != nil {
		return err
	}
	_, err = tmpDB.ExecContext(ctx, "PRAGMA journal_mode=WAL")
	tmpDB.Close()
	return err
}

// openStoreFunc opens the litestream store of a writer. It is a package var so tests
// can slow the start of replication and see the stores that it opens; in production it
// is always Store.Open.
var openStoreFunc = func(ctx context.Context, store *litestream.Store) error {
	return store.Open(ctx)
}

// startReplicationLocked builds and opens the litestream store for the current
// LocalPath. The caller must hold db.mu (or be in single-threaded Open).
func (db *DB) startReplicationLocked(ctx context.Context) error {
	client, err := newReplicaClient(db.cfg.replica(), db.cfg.BackupTo)
	if err != nil {
		return err
	}

	lsDB := litestream.NewDB(db.cfg.LocalPath)
	replica := litestream.NewReplicaWithClient(lsDB, client)
	lsDB.Replica = replica
	wireReplica(client, replica)

	levels := litestream.CompactionLevels{
		{Level: 0},
		{Level: 1, Interval: 10 * time.Second},
	}
	store := litestream.NewStore([]*litestream.DB{lsDB}, levels)
	// NewStore resets db.Logger inside its constructor, so override after. Gate
	// litestream to WARN+ so its per-interval "replica sync" INFO doesn't flood the
	// application log; s3lite logs its own lifecycle events via db.logger directly.
	lsLogger := litestreamLogger(db.logger)
	store.Logger = lsLogger.With(litestream.LogKeySystem, litestream.LogSystemStore)
	lsDB.SetLogger(store.Logger.With(litestream.LogKeyDB, filepath.Base(db.cfg.LocalPath)))
	// Make store.Close perform a bounded, durable final sync so a clean Close
	// flushes all committed writes. SetShutdownSyncTimeout propagates to lsDB.
	store.SetShutdownSyncTimeout(db.shutdownSyncTimeout)
	if err := openStoreFunc(ctx, store); err != nil {
		return fmt.Errorf("s3lite: litestream open: %w", err)
	}

	db.lsDB = lsDB
	db.store = store
	return nil
}

// ensureHandleLocked creates the single stable *sql.DB the first time it is
// needed. sql.OpenDB is lazy, so this is safe to call before the local file
// exists. The handle starts read-only: a writer turns it writable only after its
// writer entry has succeeded. The caller must hold db.mu (or be in single-threaded
// Open).
func (db *DB) ensureHandleLocked() error {
	if db.connector != nil {
		return nil
	}
	drv, err := sharedDriver()
	if err != nil {
		return err
	}
	db.connector = newStableConnector(drv, db.cfg.LocalPath, true, db.cfg.Synchronous, db.cfg.TxLock, db.cfg.BackupTo != "")
	db.DB = sql.OpenDB(db.connector)
	return nil
}

// openWriterLocked opens the writer connection, runs the migrations on it, and pings
// it. The stable handle stays read-only: the caller turns it writable after the writer
// entry has succeeded. On promote the local file has already been swapped into place.
// The writer connection uses the DSN of a writer, so with a replica it runs no
// autocheckpoint. On an error the writer connection stays open: the caller closes it
// with closeWriterLocked after it has stopped replication. The caller must hold db.mu
// (or be in single-threaded Open).
func (db *DB) openWriterLocked(ctx context.Context) error {
	// Every writable open passes here, the leader and the unleased writer alike. Local
	// writes make the position sidecar false, so it goes before the migrations and the
	// writes of the caller.
	if err := removeSidecar(db.replicaPosPath()); err != nil {
		return err
	}
	if err := db.ensureHandleLocked(); err != nil {
		return err
	}
	writerDB, err := sql.Open("sqlite", buildDSN(db.cfg.LocalPath, false, db.cfg.Synchronous, db.cfg.TxLock, db.cfg.BackupTo != ""))
	if err != nil {
		return fmt.Errorf("s3lite: open the writer connection: %w", err)
	}
	writerDB.SetMaxOpenConns(1)
	db.writerDB = writerDB
	if db.writer, err = writerDB.Conn(ctx); err != nil {
		return fmt.Errorf("s3lite: open the writer connection: %w", err)
	}
	// Each migration ends within its own call, so the writer connection holds no
	// transaction open afterwards, and never blocks a checkpoint of litestream.
	for i, m := range db.cfg.Migrations {
		if _, err := db.writer.ExecContext(ctx, m); err != nil {
			return fmt.Errorf("s3lite: migration %d: %w", i, err)
		}
	}
	return db.writer.PingContext(ctx)
}

// closeWriterLocked closes the writer connection, when one is open. Call it only after
// replication has stopped: the close can be the last close of the file, and SQLite runs
// a checkpoint then. The caller must hold db.mu (or be in single-threaded Open).
func (db *DB) closeWriterLocked() error {
	if db.writerDB == nil {
		return nil
	}
	var err error
	if db.writer != nil {
		err = db.writer.Close()
	}
	if cerr := db.writerDB.Close(); err == nil {
		err = cerr
	}
	db.writer, db.writerDB = nil, nil
	if err != nil {
		return fmt.Errorf("s3lite: close the writer connection: %w", err)
	}
	return nil
}

// openFollowerLocked puts the stable handle into read-only mode without
// replication or migrations. The caller must hold db.mu (or be in single-threaded
// Open).
func (db *DB) openFollowerLocked(ctx context.Context) error {
	if err := db.ensureHandleLocked(); err != nil {
		return err
	}
	db.connector.setMode(true)
	db.isLeader = false
	return db.DB.PingContext(ctx)
}

// Close durably flushes pending replication, stops litestream, and closes the
// database. On a replicated DB (BackupTo set) it guarantees the replica reflects
// all committed writes before returning — callers do not need a separate Sync.
// The flush is bounded by Config.ShutdownSyncTimeout (default 30s): if the
// replica cannot be reached in time, Close returns an error rather than hanging.
// With no replica configured it is a fast no-op beyond closing the DB.
// Returns the first non-nil error encountered.
func (db *DB) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), db.shutdownSyncTimeout)
	defer cancel()
	return db.CloseContext(ctx)
}

// CloseContext is like Close but bounds the final durable flush by ctx instead
// of Config.ShutdownSyncTimeout. Use it to wire Close into an existing
// graceful-shutdown deadline. The database handle is always closed even if the
// flush errors or ctx expires. For a leader it also releases the lease so a
// successor can take over immediately rather than waiting out the TTL.
//
// It is safe to call Close/CloseContext more than once sequentially: after the
// first call every later call is a nil no-op. (Concurrent calls from multiple
// goroutines are not made safe — serialise your shutdown.)
func (db *DB) CloseContext(ctx context.Context) error {
	// End a running writer entry of a promotion first, also one that waits for its
	// acquire. The cancel runs under entryMu, so no entry registers after the wait
	// below. It does not take mu, which a running entry holds during its steps.
	db.entryMu.Lock()
	if db.shutdownCancel != nil {
		db.shutdownCancel()
	}
	db.entryMu.Unlock()
	// Stop the renew/promotion loop and wait for it to exit, so it cannot
	// race the teardown below (e.g. renew a lease we are about to release, or
	// swap the sql handle mid-close). Then wait for the running entries, before mu.
	if db.loopCancel != nil {
		db.loopCancel()
	}
	db.wg.Wait()
	db.entries.Wait()

	db.mu.Lock()
	defer db.mu.Unlock()

	// Idempotent: a second (sequential) Close must not run SyncAndWait on an
	// already-closed litestream DB. The first call closed everything below.
	if db.closed {
		return nil
	}
	// Mark closed under mu before teardown: a TryPromote that is mid-restore will
	// see this when it reaches its own mu section (promote) and abort rather than
	// bring replication back up on a torn-down instance.
	db.closed = true
	wasLeader := db.isLeader // for the clean-shutdown marker, before teardown clears it

	var firstErr error
	save := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	// Flush while the WAL is still intact: closing the sql handle can checkpoint
	// and truncate the WAL, and litestream captures writes from WAL frames. The
	// explicit SyncAndWait guarantees the committed state reaches the replica
	// before teardown, bounded by ctx so an unreachable replica cannot hang Close.
	if db.lsDB != nil {
		save(db.lsDB.SyncAndWait(ctx))
	}
	if db.DB != nil {
		save(db.DB.Close())
	}
	save(db.closeReplication(ctx))
	// The writer connection closes last, after replication has stopped, so the public
	// handle never closes the file for the last time while litestream runs.
	save(db.closeWriterLocked())
	// Record a clean-shutdown marker so a later restart that re-acquires the lease
	// directly at Open can prove the local file still matches the replica and resume in
	// place instead of re-downloading it (see openDirectNeedsRestore). Only when we were
	// the leader of an s3-leased replica and every durable flush above succeeded — then
	// the replica reflects all our committed writes. Best-effort: a failed marker forces
	// a conservative restore on the next open, never a wrong resume, so it must not fail
	// Close. The marker is written only while the lease is still live after the probe
	// (see writeCleanMarkerUnderLease).
	if db.leaser != nil && wasLeader && firstErr == nil && db.lease != nil {
		if txid, err := db.latestReplicaTXID(ctx); err != nil {
			db.logger.Warn("s3lite: recording clean-shutdown marker failed; next restart will restore", "error", err)
		} else {
			db.writeCleanMarkerUnderLease(db.lease, txid, "close")
		}
	}
	// Drop the private follower cache (only followers created it; a no-op otherwise).
	// Best-effort: a leftover .follow just gets re-established or resumed next run, so a
	// removal error must not fail Close.
	if err := removeLocalDBFiles(db.followPath()); err != nil {
		db.logger.Warn("s3lite: removing follow cache failed", "error", err)
	}
	// Release the lease last — after the final sync — so a successor only takes
	// over once our writes are durable. Best effort: a lost lease is already gone.
	if db.isLeader && db.lease != nil && db.leaser != nil {
		if err := db.leaser.ReleaseLease(ctx, db.lease); err != nil && !errors.Is(err, litestream.ErrLeaseNotHeld) {
			save(err)
		}
		db.lease = nil
	}
	db.isLeader = false
	return firstErr
}

// IsLeader reports whether this instance currently holds write access: it is the
// lease holder, or the sole writer when unleased (no s3:// BackupTo). Followers
// return false until they promote. Use it to gate whether the process should
// accept writes.
func (db *DB) IsLeader() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.isLeader
}

// TryPromote attempts to acquire the writer lease immediately rather than waiting
// for the next background poll. It returns true if this instance is (or, after
// restoring the latest replica, has just become) the writer, and false if the
// lease is still held by a live writer elsewhere. On a follower it blocks for the
// restore while promoting; bound ctx to cap that wait.
//
// It never promotes two writers — acquisition is the same lease CAS the background
// loop uses, so this makes promotion happen sooner, never more often. An unleased
// sole writer (no s3:// BackupTo) is always the writer, so this returns true
// without any I/O. Safe to call concurrently. Once Close has begun it returns
// ErrClosed; callers should stop calling TryPromote when they start shutting down.
func (db *DB) TryPromote(ctx context.Context) (bool, error) {
	return db.tryPromoteOnce(ctx)
}

// YieldLease voluntarily releases the lease while keeping this instance alive as a
// read-only follower, so a peer's next write can acquire immediately instead of waiting
// out the TTL or being refused while a live-but-idle holder pins the lock. It is the
// release-on-idle handoff: the consumer, which knows its own activity, calls it when it
// goes quiet; s3lite performs a safe hand-back — fence, final durable sync, stop
// replication, record a clean-shutdown marker, then delete the lock last — so a successor
// acquiring right after sees every acked write (INVARIANTS.md #10).
//
// Pair it with Config.OnDemandPromotion: without that, this instance's own background loop
// (or an idle peer's) re-acquires the just-freed lock within a tick, making the yield
// self-defeating. With it, the yielded instance stays passive and whoever writes next
// promotes via TryPromote.
//
// It returns ErrNotLeader if the instance is not the current lease holder (a follower, an
// already-yielded instance, or an unleased sole writer). If the final sync cannot complete
// before the lease deadline the yield aborts atomically: the instance stays the leader with
// renewals running, or — if it can no longer hold the lease — takes the standard demote
// path (the only case that fires OnDemote). A successful yield never fires OnDemote. Bound
// ctx to cap how long the final sync may take. Do not call it concurrently with Close.
func (db *DB) YieldLease(ctx context.Context) error {
	if db.leaser == nil {
		return ErrNotLeader // unleased sole writer: no lease to hand off
	}
	if !db.IsLeader() { // fast path; doYield re-checks authoritatively on the loop
		return ErrNotLeader
	}
	reply := make(chan error, 1)
	select {
	case db.yieldC <- yieldRequest{ctx: ctx, reply: reply}:
	case <-db.loopDone:
		return ErrNotLeader // the loop exited (Close) before it could take the request
	case <-ctx.Done():
		return ctx.Err()
	}
	// The loop guarantees a reply once it has taken the request; loopDone is a safety net.
	select {
	case err := <-reply:
		return err
	case <-db.loopDone:
		return ErrNotLeader
	}
}

// Generation returns the lease generation, or 0 when not holding a lease (including
// an unleased sole writer). It is unique among concurrent contenders and increases
// across takeovers only while the lock object survives: an expiry or a forced steal
// bumps it (1 → 2 → 3 …), but a clean release (Close) deletes the lock, so the next
// acquirer starts again at 1.
//
// Because of that reset, do not use Generation as a cross-handoff fencing token for
// external systems: after a clean handoff a consumer sees the sequence go 1 → 2 → 1,
// which is exactly when a stale-writer fence would need it to keep increasing. What
// it is good for: telling apart two promotions within one instance's lifetime, and
// logging/diagnostics. No restore decision of s3lite reads it: a returning writer proves
// its tenure by lock owners (see INVARIANTS.md #9).
//
// A durable fencing token would require persisting an epoch next to the replica data
// (outside lock.json, which litestream's s3.Leaser owns); that is intentionally not
// built here.
func (db *DB) Generation() int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.lease == nil {
		return 0
	}
	return db.lease.Generation
}

// PromoteOutcome reports how this instance entered the writer role, letting a consumer
// that keeps state derived from the database (caches, externally stored blobs, queued
// deletions) tell a rewind-bearing takeover from a harmless resume-in-place. Both
// outcomes carry the same Generation > 1 signal, so Generation alone cannot separate
// them — that is exactly the gap this type closes.
type PromoteOutcome struct {
	// Restored is true when writer entry replaced the local database with the replica's
	// committed state: a takeover (a successor acquired the lease and could have forked
	// the lineage since this instance's tenure — anything the previous holder acked but
	// had not synced is gone), or a first-ever writer entry with no prior local file.
	// Treat it as a possible rewind: pause destructive maintenance (e.g. garbage
	// collection) and reconcile derived state before trusting the metadata again.
	//
	// It is false only for a provable resume-in-place — self-succession (a crash and
	// restart on this machine with no takeover between) or a clean restart — where the
	// local committed tail was kept intact and nothing was discarded, so no
	// reconciliation is needed.
	Restored bool
	// Generation is the lease generation at that entry, or 0 for an unleased sole writer.
	Generation int64
}

// LastPromoteOutcome reports how this instance most recently became the writer (see
// PromoteOutcome). ok is true once this instance has entered the writer role — after a
// writer Open or a later promotion — and false on a follower that has never promoted.
// The value is stable until the next writer entry; a demotion leaves it reporting the
// last one. Read it inside OnPromote, or after Open/TryPromote reports this instance is
// the writer, to decide whether derived state may have been rewound.
func (db *DB) LastPromoteOutcome() (PromoteOutcome, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.promoteOutcome, db.promoteOutcomeValid
}

// OnPromote registers a callback fired after this instance becomes the writer
// (lease acquired and replication started). It must not call Close — the callback
// runs on the lease-loop goroutine and Close blocks waiting for that goroutine to
// exit, so calling Close from here deadlocks — and it should return quickly. Set it
// before Open returns control to other goroutines; it is not safe to change
// concurrently with a role transition.
func (db *DB) OnPromote(fn func()) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.onPromote = fn
}

// OnDemote registers a callback fired after this instance loses the lease and
// stops replicating (the err explains why). The consumer must stop accepting
// writes on demotion. It must not call Close — the callback runs on the lease-loop
// goroutine and Close blocks waiting for that goroutine to exit, so calling Close
// from here deadlocks — and it should return quickly.
func (db *DB) OnDemote(fn func(error)) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.onDemote = fn
}

// OnRefresh registers a callback fired after a follower refresh swaps in newer
// state from the replica (see Config.FollowerRefreshInterval and Refresh), e.g. to
// bust caches built on the previous snapshot. It never fires for a writer or when a
// refresh finds nothing new. It runs on whichever goroutine drove the refresh: the
// internal lease loop for an interval tick, or the caller's for Refresh. It must not
// call Close — Close blocks waiting for the lease-loop goroutine to exit, so calling
// it from a callback that loop is running deadlocks — and it should return quickly.
// Set it before Open returns control to other goroutines.
func (db *DB) OnRefresh(fn func()) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.onRefresh = fn
}

// Refresh brings a follower up to the replica's latest committed state now, instead
// of waiting for the next Config.FollowerRefreshInterval tick, and reports whether the
// published state actually advanced. It is the synchronous "force freshness before
// this read" entry point: an interactive consumer can call it per statement and a
// request handler per request, paying the freshness cost only where it is needed.
// FollowerRefreshInterval is the background cadence, not a prerequisite — Refresh
// works with it unset.
//
// It never takes the writer pen: a follower stays a follower (TryPromote promotes).
// It returns (false, nil) without any work on the writer — including an unleased sole
// writer, which already holds the latest state — and on a probe that finds the replica
// unchanged: no fetch, no swap, no OnRefresh. Every refresh that does advance fires
// OnRefresh and does exactly what an interval tick does, incremental apply included.
//
// Safe from any goroutine and safe to call concurrently with itself, TryPromote and
// the background loop: they serialise on one lock, so at most one rebuild runs at a
// time and a promotion winning the race degrades this to the writer no-op. Bound ctx
// to cap how long the fetch may take; a cancelled or failed Refresh leaves the
// follower serving its current state. Once Close has begun it returns ErrClosed.
func (db *DB) Refresh(ctx context.Context) (bool, error) {
	return db.refreshFollowerOnce(ctx)
}

// Sync blocks until the replica is caught up with the current database state.
// It is a no-op when there is no replication store (BackupTo unset, or a follower
// that does not replicate). Calling it concurrently with a demotion may return an
// error: a role transition can close the store between the snapshot below and
// SyncAndWait, which correctly reports that the sync did not happen.
func (db *DB) Sync(ctx context.Context) error {
	// Snapshot lsDB under mu: demote (→ nil) and promote (→ a new store) both write
	// it under mu, so reading it unlocked is a data race with any role transition.
	db.mu.Lock()
	lsDB := db.lsDB
	db.mu.Unlock()
	if lsDB == nil {
		return nil
	}
	return lsDB.SyncAndWait(ctx)
}

// ReplicationStatus is a point-in-time snapshot of the metadata replica's
// health. It is read from the replication engine's own cached view without any
// network I/O, so it stays responsive precisely when the bucket is unreachable
// — which is exactly when a caller asks. LastSyncAt and LastError update on
// every sync attempt; LocalTXID and RemoteTXID are the last-known local and
// replica tips, and RemoteTXID is reset to zero after a failed sync, so a
// stalled replica reads as a large lag rather than a misleading ~0.
type ReplicationStatus struct {
	// Replicating is true only for a writer that runs a replication store
	// (BackupTo set). An unreplicated sole writer and every follower report
	// false with the remaining fields zero — neither drives replication.
	Replicating bool
	// LastSyncAt is when the replica last advanced (any successful upload),
	// zero if it never has. Its staleness is the primary health signal.
	LastSyncAt time.Time
	// LocalTXID is the local committed tip litestream replicates from;
	// RemoteTXID is the last position confirmed on the replica. RemoteTXID
	// below LocalTXID is the unreplicated lag.
	LocalTXID  uint64
	RemoteTXID uint64
	// InSync is true when the replica has caught up to the local tip.
	InSync bool
	// LastError is the most recent sync/checkpoint error, empty when the last
	// attempt succeeded. It is the last op's error, not a sticky latch — a
	// later success clears it, so pair it with LastSyncAt staleness to judge a
	// sustained failure.
	LastError string
}

// ReplicationStatus reports the metadata replica's health without any network
// I/O (see ReplicationStatus). Safe to call concurrently and at any role: a
// follower or an unreplicated sole writer reports Replicating=false with the
// remaining fields zero.
func (db *DB) ReplicationStatus() ReplicationStatus {
	// Snapshot lsDB under mu like Sync does: promote (→ a new store) and demote
	// (→ nil) both write it under mu, so an unlocked read races a role change.
	db.mu.Lock()
	lsDB := db.lsDB
	carried := db.lastSyncAt
	db.mu.Unlock()
	if lsDB == nil {
		return ReplicationStatus{}
	}
	// Floor the live store's sync time on the value carried across the last
	// handoff: a store built at promote reports zero until its first sync, but
	// the replica itself last advanced at `carried`, so that is the honest time.
	lastSync := lsDB.LastSuccessfulSyncAt()
	if lastSync.Before(carried) {
		lastSync = carried
	}
	st := ReplicationStatus{
		Replicating: true,
		LastSyncAt:  lastSync,
		LastError:   lsDB.SyncDiagnostic().Error,
	}
	if pos, err := lsDB.Pos(); err == nil {
		st.LocalTXID = uint64(pos.TXID)
	}
	if lsDB.Replica != nil {
		st.RemoteTXID = uint64(lsDB.Replica.Pos().TXID)
	}
	st.InSync = st.LocalTXID > 0 && st.LocalTXID == st.RemoteTXID
	return st
}

func (db *DB) closeReplication(ctx context.Context) error {
	if db.store != nil {
		return db.store.Close(ctx)
	}
	return nil
}
