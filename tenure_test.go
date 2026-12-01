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

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/benbjohnson/litestream"
	lss3 "github.com/benbjohnson/litestream/s3"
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
