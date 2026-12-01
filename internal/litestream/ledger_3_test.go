// Written by s3lite as a ledger test of its copy of litestream v0.5.18: see internal/litestream/patches/.

package litestream_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/atmin/s3lite/internal/litestream"
)

// ledger3Key names one LTX file of a ledger3Client.
type ledger3Key struct {
	level            int
	minTXID, maxTXID ltx.TXID
}

// ledger3Client is a replica client that holds its LTX files in memory. Before
// the first read of the file onFirstRead names, it calls compact and fails the
// read, as an object store does when a compaction deletes a file under a
// restore.
type ledger3Client struct {
	mu          sync.Mutex
	files       map[ledger3Key][]byte
	onFirstRead ledger3Key
	compact     func(c *ledger3Client)
	compacted   bool
}

func newLedger3Client() *ledger3Client {
	return &ledger3Client{files: make(map[ledger3Key][]byte)}
}

func (c *ledger3Client) put(level int, minTXID, maxTXID ltx.TXID, data []byte) {
	c.files[ledger3Key{level, minTXID, maxTXID}] = data
}

func (c *ledger3Client) Type() string                    { return "ledger3" }
func (c *ledger3Client) Init(context.Context) error      { return nil }
func (c *ledger3Client) SetLogger(*slog.Logger)          {}
func (c *ledger3Client) DeleteAll(context.Context) error { return nil }

func (c *ledger3Client) DeleteLTXFiles(_ context.Context, a []*ltx.FileInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, info := range a {
		delete(c.files, ledger3Key{info.Level, info.MinTXID, info.MaxTXID})
	}
	return nil
}

func (c *ledger3Client) LTXFiles(_ context.Context, level int, seek ltx.TXID, _ bool) (ltx.FileIterator, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var infos []*ltx.FileInfo
	for k, data := range c.files {
		if k.level != level || k.minTXID < seek {
			continue
		}
		infos = append(infos, &ltx.FileInfo{
			Level:     k.level,
			MinTXID:   k.minTXID,
			MaxTXID:   k.maxTXID,
			Size:      int64(len(data)),
			CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		})
	}
	slices.SortFunc(infos, func(a, b *ltx.FileInfo) int { return int(a.MinTXID) - int(b.MinTXID) })
	return ltx.NewFileInfoSliceIterator(infos), nil
}

func (c *ledger3Client) OpenLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, offset, _ int64) (io.ReadCloser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := ledger3Key{level, minTXID, maxTXID}
	data, ok := c.files[k]
	if !ok {
		return nil, os.ErrNotExist
	}
	rd := io.NopCloser(bytes.NewReader(data[offset:]))
	if c.compact != nil && !c.compacted && k == c.onFirstRead {
		return &ledger3FailingReader{client: c}, nil
	}
	return rd, nil
}

func (c *ledger3Client) WriteLTXFile(_ context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.put(level, minTXID, maxTXID, data)
	return &ltx.FileInfo{Level: level, MinTXID: minTXID, MaxTXID: maxTXID, Size: int64(len(data))}, nil
}

// ledger3FailingReader runs the compaction of its client at the first read,
// and fails that read.
type ledger3FailingReader struct {
	client *ledger3Client
}

func (r *ledger3FailingReader) Read([]byte) (int, error) {
	c := r.client
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.compacted {
		c.compacted = true
		c.compact(c)
	}
	return 0, errors.New("ledger3: the file was compacted away")
}

func (r *ledger3FailingReader) Close() error { return nil }

// ledger3LTX returns an LTX file of one page, filled with value.
func ledger3LTX(t *testing.T, minTXID, maxTXID ltx.TXID, value byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := enc.EncodePage(ltx.PageHeader{Pgno: 1}, bytes.Repeat([]byte{value}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// ledger3Sample is one call of RestoreOptions.OnProgress.
type ledger3Sample struct{ applied, total int64 }

// ledger3Restore restores the replica of c to a new file, and returns the
// samples of the progress callback and the restored bytes. With record false,
// the restore has no callback.
func ledger3Restore(t *testing.T, c litestream.ReplicaClient, record bool) ([]ledger3Sample, []byte) {
	t.Helper()
	var mu sync.Mutex
	var samples []ledger3Sample
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = filepath.Join(t.TempDir(), "restored.db")
	if record {
		opt.OnProgress = func(applied, total int64) {
			mu.Lock()
			defer mu.Unlock()
			samples = append(samples, ledger3Sample{applied, total})
		}
	}
	if err := litestream.NewReplicaWithClient(nil, c).Restore(context.Background(), opt); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	data, err := os.ReadFile(opt.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	return samples, data
}

// ledger3CheckAttempt checks the samples of one attempt of a restore: the
// first sample is (0, total), every later sample has the same total and a
// larger count, and the last sample counts the whole total.
func ledger3CheckAttempt(t *testing.T, samples []ledger3Sample, total int64) {
	t.Helper()
	if len(samples) < 2 {
		t.Fatalf("an attempt has %d samples, want the total and at least one read", len(samples))
	}
	if samples[0] != (ledger3Sample{0, total}) {
		t.Fatalf("the first sample of an attempt = %+v, want {0 %d}", samples[0], total)
	}
	for i := 1; i < len(samples); i++ {
		if samples[i].total != total {
			t.Fatalf("sample %d has the total %d, want %d", i, samples[i].total, total)
		}
		if samples[i].applied <= samples[i-1].applied {
			t.Fatalf("sample %d counts %d after %d; each read must add bytes", i, samples[i].applied, samples[i-1].applied)
		}
	}
	if last := samples[len(samples)-1]; last.applied != total {
		t.Fatalf("the last sample counts %d of %d bytes", last.applied, total)
	}
}

// TestLedger3_RestoreOnProgress proves ledger row 3: the callback reports the
// total of the plan first, then the running count after each read, across
// every file of the plan. A nil callback changes nothing in the restore.
func TestLedger3_RestoreOnProgress(t *testing.T) {
	c := newLedger3Client()
	files := [][]byte{ledger3LTX(t, 1, 1, 1), ledger3LTX(t, 2, 2, 2), ledger3LTX(t, 3, 3, 3)}
	c.put(litestream.SnapshotLevel, 1, 1, files[0])
	c.put(0, 2, 2, files[1])
	c.put(0, 3, 3, files[2])
	var total int64
	for _, data := range files {
		total += int64(len(data))
	}

	samples, withProgress := ledger3Restore(t, c, true)
	ledger3CheckAttempt(t, samples, total)

	_, withoutProgress := ledger3Restore(t, c, false)
	if !bytes.Equal(withProgress, withoutProgress) {
		t.Fatal("the restore with a progress callback wrote other bytes than the restore without one")
	}
	if !bytes.Equal(withProgress, bytes.Repeat([]byte{3}, 4096)) {
		t.Fatal("the restore did not apply the last file of the plan")
	}
}

// TestLedger3_RestoreOnProgressReportsPlanFirst proves that the callback
// reports the total as soon as the plan is known, before the restore creates its
// output. A restore that fails to create its output has reported the total.
func TestLedger3_RestoreOnProgressReportsPlanFirst(t *testing.T) {
	c := newLedger3Client()
	snapshot := ledger3LTX(t, 1, 1, 1)
	c.put(litestream.SnapshotLevel, 1, 1, snapshot)

	// A folder where the temporary file of the output must be: the restore
	// cannot create that file.
	output := filepath.Join(t.TempDir(), "restored.db")
	if err := os.Mkdir(output+".tmp", 0o700); err != nil {
		t.Fatal(err)
	}
	var samples []ledger3Sample
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = output
	opt.OnProgress = func(applied, total int64) {
		samples = append(samples, ledger3Sample{applied, total})
	}
	if err := litestream.NewReplicaWithClient(nil, c).Restore(context.Background(), opt); err == nil {
		t.Fatal("Restore created its temporary file over a folder")
	}
	if want := []ledger3Sample{{0, int64(len(snapshot))}}; !slices.Equal(samples, want) {
		t.Fatalf("samples = %+v, want %+v", samples, want)
	}
}

// TestLedger3_RestoreOnProgressStartsAgainOnRetry proves the restore progress
// of a restore that retries. A compaction deletes a file of the first plan
// during the restore, so the restore starts again with a new plan of a smaller
// total. The callback then reports (0, the new total), and counts from zero.
func TestLedger3_RestoreOnProgressStartsAgainOnRetry(t *testing.T) {
	c := newLedger3Client()
	snapshot, two, three := ledger3LTX(t, 1, 1, 1), ledger3LTX(t, 2, 2, 2), ledger3LTX(t, 3, 3, 3)
	merged := ledger3LTX(t, 2, 3, 3)
	c.put(litestream.SnapshotLevel, 1, 1, snapshot)
	c.put(0, 2, 2, two)
	c.put(0, 3, 3, three)
	c.onFirstRead = ledger3Key{0, 2, 2}
	c.compact = func(c *ledger3Client) {
		c.put(1, 2, 3, merged)
		delete(c.files, ledger3Key{0, 2, 2})
		delete(c.files, ledger3Key{0, 3, 3})
	}
	first := int64(len(snapshot) + len(two) + len(three))
	second := int64(len(snapshot) + len(merged))

	samples, data := ledger3Restore(t, c, true)
	if !c.compacted {
		t.Fatal("the restore did not read the file that the compaction deletes")
	}
	if !bytes.Equal(data, bytes.Repeat([]byte{3}, 4096)) {
		t.Fatal("the restore did not apply the merged file")
	}

	// The second attempt starts at the last sample (0, second).
	restart := -1
	for i, s := range samples {
		if s == (ledger3Sample{0, second}) {
			restart = i
		}
	}
	if restart < 1 {
		t.Fatalf("no sample starts the count again with the total %d: %+v", second, samples)
	}
	if samples[0] != (ledger3Sample{0, first}) {
		t.Fatalf("the first sample = %+v, want {0 %d}", samples[0], first)
	}
	if samples[restart-1].applied == 0 {
		t.Fatalf("the first attempt counted no bytes before the retry: %+v", samples[:restart])
	}
	for i := 1; i < restart; i++ {
		if s := samples[i]; s.total != first || s.applied <= samples[i-1].applied || s.applied > first {
			t.Fatalf("sample %d of the first attempt = %+v after %+v", i, s, samples[i-1])
		}
	}
	ledger3CheckAttempt(t, samples[restart:], second)
}
