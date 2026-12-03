package litestream

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/superfly/ltx"
)

// The split hash must agree with ltx.ChecksumReader, or a clean-close record
// written by one never matches the file at the next start.
func TestChecksumPages_MatchesLTXChecksumReader(t *testing.T) {
	const pageSize = 4096
	for _, tc := range []struct {
		name    string
		pages   uint32
		workers int
	}{
		{"empty", 0, 4},
		{"one page", 1, 4},
		{"fewer pages than workers", 3, 8},
		{"uneven split", 1001, 4},
		{"single worker", 257, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := make([]byte, int(tc.pages)*pageSize)
			for i := range data {
				data[i] = byte(i*7 + i/pageSize)
			}
			want, err := ltx.ChecksumReader(bytes.NewReader(data), pageSize)
			if err != nil {
				t.Fatal(err)
			}
			got, err := checksumPages(context.Background(), bytes.NewReader(data), pageSize, tc.pages, tc.workers)
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("checksum = %s, want %s", got, want)
			}
		})
	}
}

func TestChecksumPages_StopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	data := make([]byte, 64*4096)
	if _, err := checksumPages(ctx, bytes.NewReader(data), 4096, 64, 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}
