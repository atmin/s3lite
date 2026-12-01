package s3lite

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/atmin/s3lite/internal/litestream"
	lss3 "github.com/atmin/s3lite/internal/litestream/s3"
	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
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

// replacedOwnerReporter is implemented by a leaser that knows which lock its last
// successful acquire replaced. existed is false when that acquire created the lock.
// A leaser without it never proves a tenure.
type replacedOwnerReporter interface {
	replacedOwner() (owner string, existed bool)
}

// tenureLeaser is the leaser of s3lite. Each acquire writes a new lock owner, and each
// renewal writes the lock owner of its acquire again. So the lock owner changes at
// every acquire, and only there.
//
// The lock owner changes only inside AcquireLease. A renewal runs only while the lease
// is held, so no renewal reads the owner while an acquire writes it.
type tenureLeaser struct {
	*lss3.Leaser
	base   string
	client *tenureClient

	// The report of the last successful acquire. Only AcquireLease writes it.
	replaced        string
	replacedExisted bool
}

var _ replacedOwnerReporter = (*tenureLeaser)(nil)

// newTenureLeaser wraps inner and its client. The base of the lock owner is owner, or
// defaultOwnerBase when owner is empty. inner must have its bucket, path and client.
func newTenureLeaser(inner *lss3.Leaser, owner string) *tenureLeaser {
	if owner == "" {
		owner = defaultOwnerBase()
	}
	key := lss3.DefaultLeasePath
	if inner.Path != "" {
		key = inner.Path + "/" + lss3.DefaultLeasePath
	}
	client := newTenureClient(inner.Client(), inner.Bucket, key)
	inner.SetClient(client)
	return &tenureLeaser{Leaser: inner, base: owner, client: client}
}

// AcquireLease acquires the lease under a new lock owner, and keeps the report of its
// client on the lock that the acquire replaced.
func (l *tenureLeaser) AcquireLease(ctx context.Context) (*litestream.Lease, error) {
	owner, err := newLockOwner(l.base)
	if err != nil {
		return nil, err
	}
	l.Owner = owner
	l.client.clearReport()
	lease, err := l.Leaser.AcquireLease(ctx)
	if err != nil {
		return nil, err
	}
	l.replaced, l.replacedExisted = l.client.report()
	return lease, nil
}

// replacedOwner reports the lock owner that the last successful acquire replaced.
func (l *tenureLeaser) replacedOwner() (string, bool) {
	return l.replaced, l.replacedExisted
}

// tenureClient wraps the S3 client of the leaser, and reports the lock that the last
// put of the lock replaced. It remembers the owner and the ETag of each read of the
// lock. A successful put with If-Match equal to that ETag replaced exactly that lock,
// because the conditional write lets no other write come between the read and the
// put. Any other put of the lock reports nothing: a put with If-None-Match created the
// lock, and a failed put replaced nothing. Every call for another key passes through.
type tenureClient struct {
	inner  lss3.S3API
	bucket string
	key    string

	mu        sync.Mutex
	readETag  string // the ETag of the last read of the lock, or "" when none is known
	readOwner string
	replaced  string
	existed   bool
}

var _ lss3.S3API = (*tenureClient)(nil)

func newTenureClient(inner lss3.S3API, bucket, key string) *tenureClient {
	return &tenureClient{inner: inner, bucket: bucket, key: key}
}

func (c *tenureClient) isLock(bucket, key *string) bool {
	return aws.ToString(bucket) == c.bucket && aws.ToString(key) == c.key
}

// report returns the owner of the lock that the last put of the lock replaced, and
// whether that put replaced a lock.
func (c *tenureClient) report() (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replaced, c.existed
}

func (c *tenureClient) clearReport() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replaced, c.existed = "", false
}

// GetObject reads the object. For the lock it remembers the owner and the ETag, and
// returns the same body.
func (c *tenureClient) GetObject(ctx context.Context, in *awss3.GetObjectInput, optFns ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	out, err := c.inner.GetObject(ctx, in, optFns...)
	if !c.isLock(in.Bucket, in.Key) {
		return out, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readETag, c.readOwner = "", ""
	if err != nil {
		return out, err
	}
	body, err := io.ReadAll(out.Body)
	_ = out.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("s3lite: read lock: %w", err)
	}
	out.Body = io.NopCloser(bytes.NewReader(body))
	var lock struct {
		Owner string `json:"owner"`
	}
	if json.Unmarshal(body, &lock) == nil {
		c.readETag, c.readOwner = aws.ToString(out.ETag), lock.Owner
	}
	return out, nil
}

// PutObject writes the object. For the lock it records what the put replaced.
func (c *tenureClient) PutObject(ctx context.Context, in *awss3.PutObjectInput, optFns ...func(*awss3.Options)) (*awss3.PutObjectOutput, error) {
	out, err := c.inner.PutObject(ctx, in, optFns...)
	if !c.isLock(in.Bucket, in.Key) {
		return out, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replaced, c.existed = "", false
	if err == nil && in.IfMatch != nil && c.readETag != "" && *in.IfMatch == c.readETag {
		c.replaced, c.existed = c.readOwner, true
	}
	return out, err
}

// DeleteObject passes through.
func (c *tenureClient) DeleteObject(ctx context.Context, in *awss3.DeleteObjectInput, optFns ...func(*awss3.Options)) (*awss3.DeleteObjectOutput, error) {
	return c.inner.DeleteObject(ctx, in, optFns...)
}
