package model

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveRanges(t *testing.T) {
	t.Parallel()

	const size int64 = 100

	for _, tc := range []struct {
		name     string
		ranges   []Range
		expected []ResolvedRange
		err      error
	}{
		{
			name:     "empty request",
			ranges:   nil,
			expected: []ResolvedRange{},
		},
		{
			name: "single range",
			ranges: []Range{
				{Offset: 10, Length: 5},
			},
			expected: []ResolvedRange{
				{Range: Range{Offset: 10, Length: 5}},
			},
		},
		{
			name: "multiple ranges in one view",
			ranges: []Range{
				{Offset: 0, Length: 10},
				{Offset: 50, Length: 20},
				{Offset: 95, Length: 10},
			},
			expected: []ResolvedRange{
				{Range: Range{Offset: 0, Length: 10}},
				{Range: Range{Offset: 50, Length: 20}},
				{Range: Range{Offset: 95, Length: 5}},
			},
		},
		{
			name: "zero length ranges never read",
			ranges: []Range{
				{Offset: 0, Length: 0},
				{Offset: size, Length: 0},
			},
			expected: []ResolvedRange{
				{Range: Range{Offset: 0, Length: 0}},
				{Range: Range{Offset: size, Length: 0}},
			},
		},
		{
			name: "range at the very end is empty after clamping",
			ranges: []Range{
				{Offset: size, Length: 10},
			},
			expected: []ResolvedRange{
				{Range: Range{Offset: size, Length: 0}},
			},
		},
		{
			name: "negative offset",
			ranges: []Range{
				{Offset: -1, Length: 1},
			},
			err: ErrInvalidRange,
		},
		{
			name: "negative length",
			ranges: []Range{
				{Offset: 0, Length: -1},
			},
			err: ErrInvalidRange,
		},
		{
			name: "offset beyond file end",
			ranges: []Range{
				{Offset: size + 1, Length: 1},
			},
			err: ErrInvalidRange,
		},
		{
			name: "overflowing offset plus length",
			ranges: []Range{
				{Offset: 1, Length: 1<<63 - 1},
			},
			err: ErrInvalidRange,
		},
		{
			name: "invalid later range fails the whole request",
			ranges: []Range{
				{Offset: 0, Length: 1},
				{Offset: -5, Length: 1},
			},
			err: ErrInvalidRange,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := ResolveRanges(tc.ranges, size)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				require.Nil(t, got)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.expected, got)
		})
	}
}

func TestResolveRanges_ErrorSentinel(t *testing.T) {
	t.Parallel()

	_, err := ResolveRanges([]Range{{Offset: -1}}, 10)
	require.True(t, errors.Is(err, ErrInvalidRange))
}
