// Written by s3lite as a ledger test of its copy of litestream v0.5.18: see internal/litestream/patches/.

package s3_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/atmin/s3lite/internal/litestream/s3"
)

// ledger1Body is a body that is not a readable LTX stream and supplies the LTX
// header timestamp itself, through litestream.LTXTimestamper. An encrypting
// caller has this shape.
type ledger1Body struct {
	io.Reader
	ts time.Time
}

func (b *ledger1Body) LTXTimestamp() time.Time { return b.ts }

// ledger1SeekableBody is the same body with a known size, which the client
// uploads by another path.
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

// ledger1Put is one PUT request that the fake S3 server received.
type ledger1Put struct {
	header http.Header
	body   []byte
}

// ledger1Client returns a client for a fake S3 server that records each PUT
// request and answers it with an ETag.
func ledger1Client(t *testing.T) (*s3.ReplicaClient, <-chan ledger1Put) {
	t.Helper()
	puts := make(chan ledger1Put, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Method == http.MethodPut {
			select {
			case puts <- ledger1Put{header: r.Header.Clone(), body: body}:
			default:
			}
			w.Header().Set("ETag", `"ledger-1"`)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	c := s3.NewReplicaClient()
	c.Bucket = "bucket"
	c.Path = "replica"
	c.Region = "us-east-1"
	c.Endpoint = server.URL
	c.ForcePathStyle = true
	c.AccessKeyID = "access-key"
	c.SecretAccessKey = "secret-key"
	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return c, puts
}

// TestLedger1_WriteLTXFile_LTXTimestamp proves ledger row 1: a body that
// implements litestream.LTXTimestamper is uploaded byte for byte and never
// peeked, so it need not be LTX, and its timestamp is the CreatedAt and the
// timestamp metadata of the object.
func TestLedger1_WriteLTXFile_LTXTimestamp(t *testing.T) {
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
			c, puts := ledger1Client(t)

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

			var put ledger1Put
			select {
			case put = <-puts:
			case <-time.After(5 * time.Second):
				t.Fatal("the server received no PUT request")
			}
			got := put.header.Get("x-amz-meta-" + s3.MetadataKeyTimestamp)
			parsed, err := time.Parse(time.RFC3339Nano, got)
			if err != nil {
				t.Fatalf("timestamp metadata %q: %v", got, err)
			}
			if !parsed.Equal(want) {
				t.Fatalf("timestamp metadata = %v, want %v", parsed, want)
			}
			if !bytes.Equal(put.body, payload) {
				t.Fatalf("uploaded body = %q, want %q", put.body, payload)
			}
		})
	}

	// A plain reader still takes the peek path: a valid LTX body uploads, and a
	// body that is not LTX fails.
	t.Run("PlainReaderPeeks", func(t *testing.T) {
		c, _ := ledger1Client(t)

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
