package db

import (
	"io"
	"testing"

	"github.com/brianvoe/gofakeit/v6"
	"github.com/stretchr/testify/require"

	"github.com/glebziz/fs_db"
)

func TestDb_OpenRanges(t *testing.T) {
	t.Parallel()

	_db := newTestDb(t)

	content := []byte("the quick brown fox jumps over the lazy dog")
	key := gofakeit.UUID()
	require.NoError(t, _db.Set(testCtx, key, content))

	t.Run("delivers exactly the requested fragments", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(testCtx, key, []fs_db.Range{
			{Offset: 0, Length: 3},
			{Offset: 16, Length: 3},
			{Offset: 35, Length: 100}, // past the end: clamped
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, r.Close()) })

		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, "the"+"fox"+"lazy dog", string(got))
	})

	t.Run("zero length ranges trigger no data", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(testCtx, key, []fs_db.Range{
			{Offset: 0, Length: 0},
			{Offset: 10, Length: 0},
		})
		require.NoError(t, err)

		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Empty(t, got)
		require.NoError(t, r.Close())
	})

	t.Run("empty request", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(testCtx, key, nil)
		require.NoError(t, err)

		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Empty(t, got)
		require.NoError(t, r.Close())
	})

	t.Run("small reads across chunk boundaries", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(testCtx, key, []fs_db.Range{
			{Offset: 4, Length: 5},
			{Offset: 10, Length: 5},
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, r.Close()) })

		// Read one byte at a time to exercise buffering boundaries.
		var got []byte
		buf := make([]byte, 1)
		for {
			n, err := r.Read(buf)
			got = append(got, buf[:n]...)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
		}
		require.Equal(t, string(content[4:9])+string(content[10:15]), string(got))
	})

	t.Run("invalid range returns error and releases the handle", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(testCtx, key, []fs_db.Range{
			{Offset: int64(len(content)) + 1, Length: 1},
		})
		require.ErrorIs(t, err, fs_db.ErrInvalidRange)
		require.Nil(t, r)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(testCtx, gofakeit.UUID(), []fs_db.Range{{Offset: 0, Length: 1}})
		require.ErrorIs(t, err, fs_db.ErrNotFound)
		require.Nil(t, r)
	})
}
