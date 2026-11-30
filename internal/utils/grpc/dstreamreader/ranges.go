package dstreamreader

import (
	"errors"
	"fmt"
	"io"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/glebziz/fs_db/internal/model"
)

// Protocol-level errors of the grouped range read.
var (
	ErrRangeReaderClosed  = errors.New("range reader closed")
	ErrUnexpectedResponse = errors.New("unexpected range response")
	ErrRangeChunkOrder    = errors.New("range chunk out of order")
	ErrRangeChunkOverflow = errors.New("range chunk delivers unrequested bytes")
)

// RangeRequest builds the wire request that carries the whole group of
// ranges in a single message.
type RangeRequest[Req proto.Message] func(ranges []model.Range) Req

// rangeReader serves a fixed group of ranges from one stream request.
//
// The ranges are sent to the server in one message, so all fragments
// are served from the same confirmed file view. Only the requested
// intervals arrive on the wire; the reader reassembles them in request
// order and never exposes bytes outside them.
type rangeReader[Req proto.Message] struct {
	stream  RangeStream[Req]
	req     RangeRequest[Req]
	ranges  []model.Range
	cur     int
	total   int64
	read    int64
	buf     []byte
	started bool
	closed  bool
}

// NewRangeReader creates a reader over the given ranges. No request is
// sent until the first Read, matching the lazy behaviour of New.
func NewRangeReader[Req proto.Message](
	stream RangeStream[Req],
	req RangeRequest[Req],
	ranges []model.Range,
) io.Reader {
	// Copy so later caller mutations cannot change what is served.
	cp := make([]model.Range, len(ranges))
	copy(cp, ranges)

	var total int64
	for _, r := range cp {
		if total+r.Length < total {
			panic("dstreamreader: total range length overflows int64")
		}
		total += r.Length
	}

	return &rangeReader[Req]{
		stream: stream,
		req:    req,
		ranges: cp,
		total:  total,
	}
}

func (r *rangeReader[Req]) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.closed {
		return 0, ErrRangeReaderClosed
	}

	// All requested bytes were already delivered: finish locally. This
	// never blocks on Recv, so an empty or fully consumed request can
	// never trigger an unbounded read.
	if r.read >= r.total {
		return 0, io.EOF
	}

	if !r.started {
		if err := r.stream.Send(r.req(r.ranges)); err != nil {
			return 0, fmt.Errorf("stream send ranges: %w", err)
		}
		r.started = true
	}

	for len(r.buf) == 0 {
		// Empty ranges produce no wire data: skip them without a read.
		for r.cur < len(r.ranges) && r.ranges[r.cur].Length == 0 {
			r.cur++
		}
		if r.cur >= len(r.ranges) {
			return 0, io.EOF
		}

		chunk, err := r.recvChunk()
		if err != nil {
			return 0, err
		}
		r.buf = chunk
	}

	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	r.read += int64(n)
	r.ranges[r.cur].Length -= int64(n)
	if r.ranges[r.cur].Length == 0 {
		r.cur++
	}

	return n, nil
}

// recvChunk reads the next chunk and verifies it belongs to the range
// currently being consumed. Out-of-order, oversized or unexpected
// fragments fail the read rather than silently mis-assembling data.
func (r *rangeReader[Req]) recvChunk() ([]byte, error) {
	resp, err := r.stream.Recv()
	if err != nil {
		return nil, err
	}

	rc := resp.GetRangeChunk()
	if rc == nil || (reflect.ValueOf(rc).Kind() == reflect.Ptr && reflect.ValueOf(rc).IsNil()) {
		return nil, fmt.Errorf("%w: response without range chunk", ErrUnexpectedResponse)
	}
	idx := rc.GetRange()
	if uint32(r.cur) != idx {
		return nil, fmt.Errorf("%w: expected range %d, got %d", ErrRangeChunkOrder, r.cur, idx)
	}
	chunk := rc.GetChunk()
	if int64(len(chunk)) > r.ranges[r.cur].Length {
		return nil, fmt.Errorf("%w: range %d", ErrRangeChunkOverflow, idx)
	}

	return chunk, nil
}

// Close marks the reader as released. The underlying stream itself is
// owned by the caller and is not closed here.
func (r *rangeReader[Req]) Close() error {
	r.closed = true
	r.buf = nil
	return nil
}
