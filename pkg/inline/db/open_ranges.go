package db

import (
	"context"
	"fmt"
	"io"

	"github.com/glebziz/fs_db"
	"github.com/glebziz/fs_db/internal/model"
)

// OpenRanges opens one confirmed file view and returns a reader that
// delivers exactly the requested fragments, in order. Only bytes
// inside the ranges are read; zero-length ranges trigger no read.
func (db *db) OpenRanges(ctx context.Context, key string, ranges []fs_db.Range) (io.ReadCloser, error) {
	content, err := db.container.Store().Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("store usecase get: %w", err)
	}

	size, err := content.Seek(0, io.SeekEnd)
	if err != nil {
		_ = content.Close()
		return nil, fmt.Errorf("get size: %w", err)
	}

	resolved, err := model.ResolveRanges(ranges, size)
	if err != nil {
		_ = content.Close()
		return nil, fmt.Errorf("resolve ranges: %w", err)
	}

	return &inlineRangeReader{
		content: content,
		ranges:  resolved,
	}, nil
}

type inlineRangeReader struct {
	content model.ReadSeekCloser
	ranges  []model.ResolvedRange
	cur     int
	closed  bool
}

func (r *inlineRangeReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, fmt.Errorf("range reader: %w", io.ErrClosedPipe)
	}
	if len(p) == 0 {
		return 0, nil
	}

	// Skip empty (or fully consumed) ranges without touching the file.
	for r.cur < len(r.ranges) && r.ranges[r.cur].Length == 0 {
		r.cur++
	}
	if r.cur >= len(r.ranges) {
		return 0, io.EOF
	}

	rg := &r.ranges[r.cur]
	limit := min(rg.Length, int64(len(p)))
	n, err := r.content.ReadAt(p[:limit], rg.Offset)
	rg.Offset += int64(n)
	rg.Length -= int64(n)

	if err != nil && err != io.EOF {
		return n, fmt.Errorf("read range %d: %w", r.cur, err)
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (r *inlineRangeReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	return r.content.Close()
}
