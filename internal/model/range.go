package model

import "fmt"

// Range is a half-open byte interval [Offset, Offset+Length) inside a file.
// Length 0 describes an empty interval: it is legal and never produces
// reads or chunks.
type Range struct {
	Offset int64
	Length int64
}

// ResolvedRange is a Range clamped to the actual size of a file view.
type ResolvedRange struct {
	Range
}

// MaxRanges bounds a single request so every fragment keeps an
// addressable 32-bit range index on the wire.
const MaxRanges = 1<<32 - 1

// ResolveRanges validates every requested range against the file view
// and clamps intervals extending past the file end.
//
// All ranges are validated before any result is produced, so an invalid
// fragment fails the whole request rather than returning partial data.
func ResolveRanges(ranges []Range, size int64) ([]ResolvedRange, error) {
	if len(ranges) > MaxRanges {
		return nil, fmt.Errorf("too many ranges: %w", ErrInvalidRange)
	}

	resolved := make([]ResolvedRange, len(ranges))
	for i, r := range ranges {
		if r.Offset < 0 || r.Length < 0 {
			return nil, fmt.Errorf("range %d: %w: offset or length is negative", i, ErrInvalidRange)
		}
		if r.Offset > size {
			return nil, fmt.Errorf("range %d: %w: offset %d exceeds file size %d", i, ErrInvalidRange, r.Offset, size)
		}
		if r.Offset+r.Length < r.Offset {
			return nil, fmt.Errorf("range %d: %w: offset+length overflows", i, ErrInvalidRange)
		}

		end := min(r.Offset+r.Length, size)
		resolved[i] = ResolvedRange{
			Range: Range{
				Offset: r.Offset,
				Length: end - r.Offset,
			},
		}
	}

	return resolved, nil
}
