package s3lite

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/atmin/s3lite/internal/litestream"
	lss3 "github.com/atmin/s3lite/internal/litestream/s3"
	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// memS3 is an in-memory object store with the conditional writes of the lock: a put
// with If-Match needs the current ETag, and a put with If-None-Match needs no object.
type memS3 struct {
	mu   sync.Mutex
	objs map[string]memObject
	n    int
}

type memObject struct {
	body []byte
	etag string
}

var errMemPrecondition = errors.New("memS3: precondition failed")

func newMemS3() *memS3 { return &memS3{objs: map[string]memObject{}} }

func (m *memS3) GetObject(_ context.Context, in *awss3.GetObjectInput, _ ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objs[aws.ToString(in.Key)]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return &awss3.GetObjectOutput{
		Body: io.NopCloser(bytes.NewReader(o.body)),
		ETag: aws.String(o.etag),
	}, nil
}

func (m *memS3) PutObject(_ context.Context, in *awss3.PutObjectInput, _ ...func(*awss3.Options)) (*awss3.PutObjectOutput, error) {
	body, err := io.ReadAll(in.Body)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := aws.ToString(in.Key)
	cur, exists := m.objs[key]
	if in.IfNoneMatch != nil && exists {
		return nil, errMemPrecondition
	}
	if in.IfMatch != nil && (!exists || cur.etag != *in.IfMatch) {
		return nil, errMemPrecondition
	}
	m.n++
	etag := fmt.Sprintf(`"etag-%d"`, m.n)
	m.objs[key] = memObject{body: body, etag: etag}
	return &awss3.PutObjectOutput{ETag: aws.String(etag)}, nil
}

func (m *memS3) DeleteObject(_ context.Context, in *awss3.DeleteObjectInput, _ ...func(*awss3.Options)) (*awss3.DeleteObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := aws.ToString(in.Key)
	cur, exists := m.objs[key]
	if !exists {
		return nil, &types.NoSuchKey{}
	}
	if in.IfMatch != nil && cur.etag != *in.IfMatch {
		return nil, errMemPrecondition
	}
	delete(m.objs, key)
	return &awss3.DeleteObjectOutput{}, nil
}

// lockOwner returns the owner field of the object at key.
func (m *memS3) lockOwner(t *testing.T, key string) string {
	t.Helper()
	m.mu.Lock()
	o, ok := m.objs[key]
	m.mu.Unlock()
	if !ok {
		t.Fatalf("no object at %s", key)
	}
	var l litestream.Lease
	if err := json.Unmarshal(o.body, &l); err != nil {
		t.Fatalf("decode %s: %v", key, err)
	}
	return l.Owner
}

// memLockKey is the lock key of a leaser from newMemTenureLeaser.
const memLockKey = "db/lock.json"

// newMemTenureLeaser builds the leaser of newLeaser for owner over a memS3 client.
func newMemTenureLeaser(owner string, client *memS3) *tenureLeaser {
	inner := lss3.NewLeaser()
	inner.Bucket = "bucket"
	inner.Path = "db"
	inner.SetClient(client)
	return newTenureLeaser(inner, owner)
}

// stubS3 returns fixed outputs and records the inputs it received.
type stubS3 struct {
	getOut *awss3.GetObjectOutput
	getErr error
	putOut *awss3.PutObjectOutput
	putErr error
	delOut *awss3.DeleteObjectOutput

	getIn *awss3.GetObjectInput
	putIn *awss3.PutObjectInput
	delIn *awss3.DeleteObjectInput
}

func (s *stubS3) GetObject(_ context.Context, in *awss3.GetObjectInput, _ ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
	s.getIn = in
	return s.getOut, s.getErr
}

func (s *stubS3) PutObject(_ context.Context, in *awss3.PutObjectInput, _ ...func(*awss3.Options)) (*awss3.PutObjectOutput, error) {
	s.putIn = in
	return s.putOut, s.putErr
}

func (s *stubS3) DeleteObject(_ context.Context, in *awss3.DeleteObjectInput, _ ...func(*awss3.Options)) (*awss3.DeleteObjectOutput, error) {
	s.delIn = in
	return s.delOut, nil
}

// lockBody is the body of a lock object with owner.
func lockBody(t *testing.T, owner string) []byte {
	t.Helper()
	b, err := json.Marshal(&litestream.Lease{Generation: 1, Owner: owner})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// readLock reads the lock through c and returns its ETag.
func readLock(t *testing.T, c *tenureClient) string {
	t.Helper()
	out, err := c.GetObject(context.Background(), &awss3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String(memLockKey)})
	if err != nil {
		t.Fatalf("get lock: %v", err)
	}
	if _, err := io.ReadAll(out.Body); err != nil {
		t.Fatal(err)
	}
	return aws.ToString(out.ETag)
}

// putLock writes a lock with owner through c, with the condition of cond.
func putLock(c *tenureClient, owner string, cond func(*awss3.PutObjectInput)) (string, error) {
	b, _ := json.Marshal(&litestream.Lease{Generation: 1, Owner: owner})
	in := &awss3.PutObjectInput{Bucket: aws.String("bucket"), Key: aws.String(memLockKey), Body: bytes.NewReader(b)}
	cond(in)
	out, err := c.PutObject(context.Background(), in)
	if err != nil {
		return "", err
	}
	return aws.ToString(out.ETag), nil
}

func ifMatch(etag string) func(*awss3.PutObjectInput) {
	return func(in *awss3.PutObjectInput) { in.IfMatch = aws.String(etag) }
}

func ifNoneMatch(in *awss3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }

// assertReport checks the replaced owner that c reports.
func assertReport(t *testing.T, c *tenureClient, wantOwner string, wantExisted bool) {
	t.Helper()
	if owner, existed := c.report(); owner != wantOwner || existed != wantExisted {
		t.Fatalf("report = (%q, %v), want (%q, %v)", owner, existed, wantOwner, wantExisted)
	}
}

func TestTenureClientReportsReplacedOwner(t *testing.T) {
	// A put with If-Match equal to the ETag of the last read replaced exactly the lock of
	// that read, so the wrapper reports its owner.
	inner := newMemS3()
	c := newTenureClient(inner, "bucket", memLockKey)
	if _, err := putLock(c, "a#1", ifNoneMatch); err != nil {
		t.Fatal(err)
	}
	etag := readLock(t, c)
	if _, err := putLock(c, "b#2", ifMatch(etag)); err != nil {
		t.Fatal(err)
	}
	assertReport(t, c, "a#1", true)

	// The leaser reports the same for its last successful acquire.
	l := newMemTenureLeaser("node", newMemS3())
	l.TTL = -time.Second // each lease has expired by the next acquire
	if _, err := l.AcquireLease(context.Background()); err != nil {
		t.Fatal(err)
	}
	first := l.client.inner.(*memS3).lockOwner(t, memLockKey)
	if _, err := l.AcquireLease(context.Background()); err != nil {
		t.Fatal(err)
	}
	if owner, existed := l.replacedOwner(); owner != first || !existed {
		t.Fatalf("replacedOwner = (%q, %v), want (%q, true)", owner, existed, first)
	}
}

func TestTenureClientReportsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, c *tenureClient)
	}{
		{"a put with If-None-Match created the lock", func(t *testing.T, c *tenureClient) {
			if _, err := putLock(c, "a#1", ifNoneMatch); err != nil {
				t.Fatal(err)
			}
			etag := readLock(t, c)
			if _, err := putLock(c, "b#2", ifMatch(etag)); err != nil {
				t.Fatal(err)
			}
			if _, err := c.DeleteObject(context.Background(), &awss3.DeleteObjectInput{Bucket: aws.String("bucket"), Key: aws.String(memLockKey)}); err != nil {
				t.Fatal(err)
			}
			readLockMissing(t, c)
			if _, err := putLock(c, "c#3", ifNoneMatch); err != nil {
				t.Fatal(err)
			}
		}},
		{"a failed put replaced nothing", func(t *testing.T, c *tenureClient) {
			if _, err := putLock(c, "a#1", ifNoneMatch); err != nil {
				t.Fatal(err)
			}
			etag := readLock(t, c)
			if _, err := putLock(c, "b#2", ifMatch(etag)); err != nil { // the lock of a peer
				t.Fatal(err)
			}
			if _, err := putLock(c, "c#3", ifMatch(etag)); err == nil {
				t.Fatal("test setup: the put with a stale ETag must fail")
			}
		}},
		{"a put whose If-Match differs from the last read ETag", func(t *testing.T, c *tenureClient) {
			if _, err := putLock(c, "a#1", ifNoneMatch); err != nil {
				t.Fatal(err)
			}
			etag := readLock(t, c)
			renewed, err := putLock(c, "b#2", ifMatch(etag))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := putLock(c, "b#2", ifMatch(renewed)); err != nil { // a renewal
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTenureClient(newMemS3(), "bucket", memLockKey)
			tc.run(t, c)
			assertReport(t, c, "", false)
		})
	}
}

// readLockMissing reads a lock that does not exist through c.
func readLockMissing(t *testing.T, c *tenureClient) {
	t.Helper()
	if _, err := c.GetObject(context.Background(), &awss3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String(memLockKey)}); err == nil {
		t.Fatal("test setup: the lock must not exist")
	}
}

func TestTenureClientPassesThrough(t *testing.T) {
	ctx := context.Background()

	t.Run("the body of the lock", func(t *testing.T) {
		for _, body := range [][]byte{lockBody(t, "a#1"), append(lockBody(t, "a#1"), "\n  "...), []byte("not json")} {
			stub := &stubS3{getOut: &awss3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(body)), ETag: aws.String(`"e1"`)}}
			c := newTenureClient(stub, "bucket", memLockKey)
			out, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String(memLockKey)})
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(out.Body)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, body) || aws.ToString(out.ETag) != `"e1"` {
				t.Fatalf("GetObject returned body %q and ETag %s, want %q and \"e1\"", got, aws.ToString(out.ETag), body)
			}
		}
	})

	t.Run("another key", func(t *testing.T) {
		getOut := &awss3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader([]byte("data"))), ETag: aws.String(`"e1"`)}
		putOut := &awss3.PutObjectOutput{ETag: aws.String(`"e2"`)}
		delOut := &awss3.DeleteObjectOutput{}
		stub := &stubS3{getOut: getOut, putOut: putOut, delOut: delOut}
		c := newTenureClient(stub, "bucket", memLockKey)
		for _, in := range []struct{ bucket, key string }{{"bucket", "db/other"}, {"other", memLockKey}} {
			getIn := &awss3.GetObjectInput{Bucket: aws.String(in.bucket), Key: aws.String(in.key)}
			if out, err := c.GetObject(ctx, getIn); err != nil || out != getOut || stub.getIn != getIn {
				t.Fatalf("GetObject of %s/%s did not pass through: out %p, in %p, err %v", in.bucket, in.key, out, stub.getIn, err)
			}
			putIn := &awss3.PutObjectInput{Bucket: aws.String(in.bucket), Key: aws.String(in.key), IfMatch: aws.String(`"e1"`)}
			if out, err := c.PutObject(ctx, putIn); err != nil || out != putOut || stub.putIn != putIn {
				t.Fatalf("PutObject of %s/%s did not pass through: out %p, in %p, err %v", in.bucket, in.key, out, stub.putIn, err)
			}
			delIn := &awss3.DeleteObjectInput{Bucket: aws.String(in.bucket), Key: aws.String(in.key)}
			if out, err := c.DeleteObject(ctx, delIn); err != nil || out != delOut || stub.delIn != delIn {
				t.Fatalf("DeleteObject of %s/%s did not pass through: out %p, in %p, err %v", in.bucket, in.key, out, stub.delIn, err)
			}
			assertReport(t, c, "", false)
		}
	})

	t.Run("another key keeps the report", func(t *testing.T) {
		inner := newMemS3()
		c := newTenureClient(inner, "bucket", memLockKey)
		if _, err := putLock(c, "a#1", ifNoneMatch); err != nil {
			t.Fatal(err)
		}
		etag := readLock(t, c)
		if _, err := putLock(c, "b#2", ifMatch(etag)); err != nil {
			t.Fatal(err)
		}
		other := &awss3.PutObjectInput{Bucket: aws.String("bucket"), Key: aws.String("db/other"), Body: bytes.NewReader(nil), IfNoneMatch: aws.String("*")}
		if _, err := c.PutObject(ctx, other); err != nil {
			t.Fatal(err)
		}
		if _, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("bucket"), Key: aws.String("db/other")}); err != nil {
			t.Fatal(err)
		}
		assertReport(t, c, "a#1", true)
	})
}
