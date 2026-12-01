//go:build integration

package s3lite_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"

	"github.com/atmin/s3lite"
)

// TestCrashReacquireResumedTenureSurvivesRestoreS3 is the full-fidelity repro of
// tasks/crash-reacquire-rewind-repro.md: a leased writer over real S3 semantics
// (MinIO) is SIGKILLed with a dirty WAL and a lingering lease; the same machine
// restarts it against the same LocalPath, where it retries Open until the TTL
// expires and the direct acquire succeeds (INVARIANTS.md #9's Open-direct
// re-entry); the successor tenure commits, syncs, and closes cleanly; a fresh
// node's restore must then see both tenures in full. Everything the in-process
// TestOpenDirectCrashSelfSuccessionResumesTail fakes is real here: the SIGKILL
// (the WAL stays un-checkpointed), the lease CAS, and the S3 replica.
func TestCrashReacquireResumedTenureSurvivesRestoreS3(t *testing.T) {
	if testing.Short() {
		t.Skip("crash harness re-execs the test binary; skipped under -short")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	env := startMinIO(ctx, t, "reacquire")

	const ttl = 3 * time.Second
	root := t.TempDir()
	out := runCrashReacquireScenario(t,
		filepath.Join(root, "node.sqlite3"), "s3://reacquire/db",
		env.cfg, leaseChildEnv(ttl, "node", env.cfg))

	// The guard's decision must be the self-succession resume of the tenure proof —
	// the kill left the lock object in place, so the successor's acquire replaced the
	// lock of the recorded tenure. A restore here would silently drop
	// the crashed tenure's unshipped tail (the data assertions would catch it only
	// when the kill left one).
	if !strings.Contains(out, "open resuming in place (self-succession)") {
		t.Fatalf("successor did not resume via self-succession; child output:\n%s", out)
	}
}

// TestCrashThenCleanReleaseByPeerRestoresS3 is the first sequence of the tenure fault
// over a real lease and MinIO (INVARIANTS.md #9). Child A is SIGKILLed with an
// unsynced tail. B takes the expired lease, writes and closes cleanly, so the lock is
// deleted. Child C takes a new lock, writes and is SIGKILLed, so its lock stays until
// it expires. A then reopens its own path as a writer. Its acquire is one generation
// above its own, but it replaced the lock of C, so it must restore: the rows of B and
// C survive.
func TestCrashThenCleanReleaseByPeerRestoresS3(t *testing.T) {
	if testing.Short() {
		t.Skip("crash harness re-execs the test binary; skipped under -short")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	env := startMinIO(ctx, t, "cleanrelease")
	const ttl = 3 * time.Second
	const bucketURL = "s3://cleanrelease/db"
	const bRows, bBase, cBase = 10, 2_000_000, 3_000_000
	root := t.TempDir()
	nodePath := filepath.Join(root, "node.sqlite3")

	// openWriter retries Open until the lease of a killed child expires.
	openWriter := func(path, owner string) *s3lite.DB {
		t.Helper()
		for {
			db, err := s3lite.Open(ctx, s3lite.Config{
				LocalPath: path, BackupTo: bucketURL, S3: env.cfg, Role: s3lite.RoleWriter,
				Owner: owner, LeaseTTL: ttl, Migrations: []string{childSchema},
			})
			if err == nil {
				return db
			}
			var held *litestream.LeaseExistsError
			if !errors.As(err, &held) || ctx.Err() != nil {
				t.Fatalf("open %s: %v", owner, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	aAcked := runCrashChildUntilKilled(t,
		crashChildCmd(t, "crash", nodePath, bucketURL, leaseChildEnv(ttl, "node", env.cfg)...))

	b := openWriter(filepath.Join(root, "b.sqlite3"), "b")
	if g := b.Generation(); g != 2 {
		t.Fatalf("test setup: B took generation %d, want 2", g)
	}
	for i := bBase + 1; i <= bBase+bRows; i++ {
		if _, err := b.ExecContext(ctx, `INSERT INTO items (id) VALUES (?)`, i); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Close(); err != nil { // ships the rows of B and deletes the lock
		t.Fatal(err)
	}

	// C syncs its first row before its first ack, so the replica holds a row of C.
	cEnv := append(leaseChildEnv(ttl, "c", env.cfg), crashEnvBase+"="+strconv.Itoa(cBase), crashEnvSync+"=1")
	cAcked := runCrashChildUntilKilled(t,
		crashChildCmd(t, "crash", filepath.Join(root, "c.sqlite3"), bucketURL, cEnv...))

	a := openWriter(nodePath, "node")
	if g := a.Generation(); g != 2 {
		t.Fatalf("test setup: A took generation %d, want 2", g)
	}
	if out, ok := a.LastPromoteOutcome(); !ok || !out.Restored {
		t.Fatalf("A must restore after the tenures of B and C; LastPromoteOutcome = %+v ok=%v", out, ok)
	}
	// A row can commit and ship after the last ack that the parent read, so each killed
	// child may leave one row more than it acked.
	assertTenures := func(db *sql.DB, who string) {
		t.Helper()
		var aCount, bCount, cCount int
		var aMax, cMin, cMax sql.NullInt64
		if err := db.QueryRowContext(ctx, `SELECT
			(SELECT count(*) FROM items WHERE id <= ?), (SELECT max(id) FROM items WHERE id <= ?),
			(SELECT count(*) FROM items WHERE id > ? AND id <= ?),
			(SELECT count(*) FROM items WHERE id > ?), (SELECT min(id) FROM items WHERE id > ?), (SELECT max(id) FROM items WHERE id > ?)`,
			bBase, bBase, bBase, cBase, cBase, cBase, cBase).Scan(&aCount, &aMax, &bCount, &cCount, &cMin, &cMax); err != nil {
			t.Fatalf("%s: read rows: %v", who, err)
		}
		if bCount != bRows {
			t.Fatalf("%s: %d rows of B, want %d: the restore lost the clean tenure of B", who, bCount, bRows)
		}
		if cCount == 0 || cMin.Int64 != cBase+1 || cMax.Int64-cBase != int64(cCount) || cMax.Int64 > int64(cAcked)+1 {
			t.Fatalf("%s: rows of C = %d in [%d,%d], want a contiguous synced prefix from %d, at most %d",
				who, cCount, cMin.Int64, cMax.Int64, cBase+1, cAcked+1)
		}
		if int64(aCount) != aMax.Int64 || aMax.Int64 > int64(aAcked)+1 {
			t.Fatalf("%s: rows of A = %d with max %d, want a contiguous prefix of at most %d", who, aCount, aMax.Int64, aAcked+1)
		}
	}
	assertTenures(a.DB, "the restored writer")
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	fresh, err := s3lite.Open(ctx, s3lite.Config{
		LocalPath: filepath.Join(root, "fresh.sqlite3"), RestoreFrom: bucketURL, S3: env.cfg,
	})
	if err != nil {
		t.Fatalf("fresh restore: %v", err)
	}
	defer fresh.Close()
	assertTenures(fresh.DB, "a fresh restore")
}

// leaseChildEnv carries the leased-writer settings into a re-exec'd crash child:
// RoleWriter with the given TTL and owner, against the MinIO endpoint under test.
func leaseChildEnv(ttl time.Duration, owner string, cfg s3lite.S3Config) []string {
	return []string{
		crashEnvRole + "=writer",
		crashEnvTTL + "=" + ttl.String(),
		crashEnvOwner + "=" + owner,
		crashEnvS3Endpoint + "=" + cfg.Endpoint,
		crashEnvS3Region + "=" + cfg.Region,
		crashEnvS3Key + "=" + cfg.AccessKeyID,
		crashEnvS3Secret + "=" + cfg.SecretAccessKey,
	}
}
