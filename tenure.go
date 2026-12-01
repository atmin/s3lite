package s3lite

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"

	"github.com/benbjohnson/litestream"
	lss3 "github.com/benbjohnson/litestream/s3"
)

// defaultOwnerBase is the base of the lock owner when Config.Owner is empty:
// <hostname>:<pid>, the default owner of the leaser.
func defaultOwnerBase() string {
	host, _ := os.Hostname()
	if host == "" {
		return fmt.Sprintf("pid-%d", os.Getpid())
	}
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}

// newLockOwner returns the lock owner of a new acquire: base, "#" and a tenure id of
// 16 random bytes in hex. No two acquires write the same lock owner.
func newLockOwner(base string) (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("s3lite: generate tenure id: %w", err)
	}
	return base + "#" + hex.EncodeToString(b), nil
}

// tenureLeaser is the leaser of s3lite. Each acquire writes a new lock owner, and each
// renewal writes the lock owner of its acquire again. So the lock owner changes at
// every acquire, and only there.
//
// The lock owner changes only inside AcquireLease. A renewal runs only while the lease
// is held, so no renewal reads the owner while an acquire writes it.
type tenureLeaser struct {
	*lss3.Leaser
	base string
}

// newTenureLeaser wraps inner. The base of the lock owner is owner, or
// defaultOwnerBase when owner is empty.
func newTenureLeaser(inner *lss3.Leaser, owner string) *tenureLeaser {
	if owner == "" {
		owner = defaultOwnerBase()
	}
	return &tenureLeaser{Leaser: inner, base: owner}
}

// AcquireLease acquires the lease under a new lock owner.
func (l *tenureLeaser) AcquireLease(ctx context.Context) (*litestream.Lease, error) {
	owner, err := newLockOwner(l.base)
	if err != nil {
		return nil, err
	}
	l.Owner = owner
	return l.Leaser.AcquireLease(ctx)
}
