// Written by s3lite as a ledger test of its copy of litestream v0.5.18: see internal/litestream/patches/.

package file_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/atmin/s3lite/internal/litestream/file"
)

// ledger1Body is a body that is not a readable LTX stream and supplies the LTX
// header timestamp itself, through litestream.LTXTimestamper. An encrypting
// caller has this shape.
type ledger1Body struct {
	io.Reader
	ts time.Time
}

func (b *ledger1Body) LTXTimestamp() time.Time { return b.ts }

// ledger1SeekableBody is the same body with a known size, which a backend may
// rewind.
type ledger1SeekableBody struct {
	*bytes.Reader
	ts time.Time
}

func (b *ledger1SeekableBody) LTXTimestamp() time.Time { return b.ts }

// ledger1LTX returns a valid LTX file with no pages, whose header carries ts.
// minTXID must be above 1: a file from TXID 1 is a snapshot, which has no
// pre-apply checksum.
func ledger1LTX(t *testing.T, minTXID, maxTXID ltx.TXID, ts time.Time) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ltx.NewEncoder(&buf)
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}
	if err := enc.EncodeHeader(ltx.Header{
		Version:          ltx.Version,
		PageSize:         4096,
		MinTXID:          minTXID,
		MaxTXID:          maxTXID,
		Timestamp:        ts.UnixMilli(),
		PreApplyChecksum: ltx.ChecksumFlag | 1,
	}); err != nil {
		t.Fatalf("EncodeHeader: %v", err)
	}
	enc.SetPostApplyChecksum(ltx.ChecksumFlag)
	if err := enc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return buf.Bytes()
}

// TestLedger1_WriteLTXFile_LTXTimestamp proves ledger row 1: a body that
// implements litestream.LTXTimestamper is written byte for byte and never
// peeked, so it need not be LTX, and its timestamp becomes the CreatedAt and
// the ModTime of the file.
func TestLedger1_WriteLTXFile_LTXTimestamp(t *testing.T) {
	// An LTX header holds milliseconds, so the timestamp has no finer part.
	want := time.Date(2026, 7, 30, 12, 0, 0, 0, time.UTC)
	payload := []byte("not an LTX stream, only opaque bytes")

	for _, tc := range []struct {
		name string
		body io.Reader
	}{
		{"Stream", &ledger1Body{Reader: bytes.NewReader(payload), ts: want}},
		{"Seekable", &ledger1SeekableBody{Reader: bytes.NewReader(payload), ts: want}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := file.NewReplicaClient(t.TempDir())

			info, err := c.WriteLTXFile(context.Background(), 0, 1, 2, tc.body)
			if err != nil {
				t.Fatalf("WriteLTXFile: %v", err)
			}
			if !info.CreatedAt.Equal(want) {
				t.Fatalf("CreatedAt = %v, want %v", info.CreatedAt, want)
			}
			if info.Size != int64(len(payload)) {
				t.Fatalf("Size = %d, want %d", info.Size, len(payload))
			}

			got, err := os.ReadFile(c.LTXFilePath(0, 1, 2))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("stored body = %q, want %q", got, payload)
			}
			fi, err := os.Stat(c.LTXFilePath(0, 1, 2))
			if err != nil {
				t.Fatal(err)
			}
			if !fi.ModTime().Equal(want) {
				t.Fatalf("ModTime = %v, want %v", fi.ModTime(), want)
			}
		})
	}

	// A plain reader still takes the peek path: the timestamp comes from the LTX
	// header, and a body that is not LTX fails.
	t.Run("PlainReaderPeeks", func(t *testing.T) {
		c := file.NewReplicaClient(t.TempDir())

		info, err := c.WriteLTXFile(context.Background(), 0, 2, 2, bytes.NewReader(ledger1LTX(t, 2, 2, want)))
		if err != nil {
			t.Fatalf("WriteLTXFile: %v", err)
		}
		if !info.CreatedAt.Equal(want) {
			t.Fatalf("CreatedAt = %v, want the header timestamp %v", info.CreatedAt, want)
		}
		if _, err := c.WriteLTXFile(context.Background(), 0, 3, 4, bytes.NewReader(payload)); err == nil {
			t.Fatal("WriteLTXFile accepted a plain reader that is not LTX")
		}
	})
}
