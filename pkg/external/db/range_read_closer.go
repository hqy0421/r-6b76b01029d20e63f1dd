package db

import (
	"fmt"
	"io"
)

// rangeReadCloser wraps the range reader and releases the gRPC stream
// on Close, satisfying the resource-reclamation contract.
type rangeReadCloser struct {
	io.Reader
	stream rangeStream
	closed bool
}

func (c *rangeReadCloser) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true

	if err := c.stream.CloseSend(); err != nil {
		return fmt.Errorf("close send: %w", err)
	}
	return nil
}
