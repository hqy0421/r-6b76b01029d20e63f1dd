package store

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/glebziz/fs_db"
	"github.com/glebziz/fs_db/internal/model"
	store "github.com/glebziz/fs_db/internal/proto"
)

func TestService_GetFileV2(t *testing.T) {
	t.Parallel()

	const (
		zero int64 = iota

		key     = "key"
		content = "content"
	)

	for _, tc := range []struct {
		name    string
		prepare prepareFunc
		errCode codes.Code
	}{
		{
			name: "success legacy",
			prepare: func(td *testDeps) {
				expectOpen(td, key, content)
				expectSendSize(td, len(content))

				td.g2Stream.EXPECT().
					Recv().
					Return(&store.GetFileV2Request{
						Data: &store.GetFileV2Request_Pos{
							Pos: &store.Seek{
								Offset: zero,
								Dir:    store.Seek_SeekCurrent,
							},
						},
					}, nil)

				td.r.EXPECT().
					Read(gomock.Any()).
					DoAndReturn(func(p []byte) (int, error) {
						copy(p, content)

						return len(content), nil
					})

				td.g2Stream.EXPECT().
					Send(&store.GetFileV2Response{
						Data: &store.GetFileV2Response_Chunk{
							Chunk: []byte(content),
						},
					}).
					Return(nil)

				td.g2Stream.EXPECT().
					Recv().
					Return(nil, io.EOF)
			},
		},
		{
			name: "success ranges",
			prepare: func(td *testDeps) {
				expectOpen(td, key, content)
				expectSendSize(td, len(content))

				td.g2Stream.EXPECT().
					Recv().
					Return(&store.GetFileV2Request{
						Data: &store.GetFileV2Request_Ranges{
							Ranges: &store.Ranges{
								Ranges: []*store.Range{
									{Offset: 0, Length: 3},
									{Offset: 4, Length: 2},
								},
							},
						},
					}, nil)

				expectRangeCursor(td)
				expectRangeRead(td, 0, int64(0), content[:3])
				expectRangeRead(td, 1, int64(4), content[4:6])

				td.g2Stream.EXPECT().
					Recv().
					Return(nil, io.EOF)
			},
		},
		{
			name: "Recv error",
			prepare: func(td *testDeps) {
				td.g2Stream.EXPECT().
					Recv().
					Return(nil, assert.AnError)
			},
			errCode: codes.Internal,
		},
		{
			name: "Get error",
			prepare: func(td *testDeps) {
				td.g2Stream.EXPECT().
					Context().
					Return(context.Background())

				td.g2Stream.EXPECT().
					Recv().
					Return(&store.GetFileV2Request{
						Data: &store.GetFileV2Request_Header{
							Header: &store.FileHeader{},
						},
					}, nil)

				td.suc.EXPECT().
					Get(gomock.Any(), gomock.Any()).
					Return(nil, assert.AnError)
			},
			errCode: codes.Internal,
		},
		{
			name: "getSize error",
			prepare: func(td *testDeps) {
				td.g2Stream.EXPECT().
					Context().
					Return(context.Background())

				td.g2Stream.EXPECT().
					Recv().
					Return(&store.GetFileV2Request{
						Data: &store.GetFileV2Request_Header{
							Header: &store.FileHeader{},
						},
					}, nil)

				td.suc.EXPECT().
					Get(gomock.Any(), gomock.Any()).
					Return(td.r, nil)

				td.r.EXPECT().
					Close().
					Return(nil)

				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(zero, assert.AnError)
			},
			errCode: codes.Internal,
		},
		{
			name: "Send size error",
			prepare: func(td *testDeps) {
				td.g2Stream.EXPECT().
					Context().
					Return(context.Background())

				td.g2Stream.EXPECT().
					Recv().
					Return(&store.GetFileV2Request{
						Data: &store.GetFileV2Request_Header{
							Header: &store.FileHeader{},
						},
					}, nil)

				td.suc.EXPECT().
					Get(gomock.Any(), gomock.Any()).
					Return(td.r, nil)

				td.r.EXPECT().
					Close().
					Return(nil)

				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(int64(len(content)), nil)

				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(zero, nil)

				td.g2Stream.EXPECT().
					Send(gomock.Any()).
					Return(assert.AnError)
			},
			errCode: codes.Internal,
		},
		{
			name: "invalid range before any chunk",
			prepare: func(td *testDeps) {
				expectOpen(td, key, content)
				expectSendSize(td, len(content))

				td.g2Stream.EXPECT().
					Recv().
					Return(&store.GetFileV2Request{
						Data: &store.GetFileV2Request_Ranges{
							Ranges: &store.Ranges{
								Ranges: []*store.Range{
									{Offset: 0, Length: 1},
									{Offset: int64(len(content)) + 1, Length: 1},
								},
							},
						},
					}, nil)

				expectRangeCursor(td)
			},
			errCode: codes.InvalidArgument,
		},
		{
			name: "cancellation still releases the file handle",
			prepare: func(td *testDeps) {
				expectOpen(td, key, content)
				expectSendSize(td, len(content))

				td.g2Stream.EXPECT().
					Recv().
					Return(nil, context.Canceled)
			},
			errCode: codes.Internal,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			td := newTestDeps(t)
			tc.prepare(td)

			s := td.newService()
			err := s.GetFileV2(td.g2Stream)
			require.Equal(t, tc.errCode, status.Code(err))
		})
	}
}

func Test_sendRanges(t *testing.T) {
	t.Parallel()

	const content = "0123456789"

	for _, tc := range []struct {
		name    string
		size    int64
		ranges  []*store.Range
		prepare func(td *testDeps)
		err     error
	}{
		{
			name: "success multiple ranges",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: 0, Length: 3},
				{Offset: 5, Length: 2},
				{Offset: 8, Length: 10}, // clamped to the file end
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
				expectRangeRead(td, 0, 0, content[:3])
				expectRangeRead(td, 1, 5, content[5:7])
				expectRangeRead(td, 2, 8, content[8:])
			},
		},
		{
			name:   "empty ranges send nothing",
			size:   int64(len(content)),
			ranges: nil,
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
			},
		},
		{
			name: "zero length ranges do not read",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: 0, Length: 0},
				{Offset: int64(len(content)), Length: 0},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
			},
		},
		{
			name:   "nil range",
			size:   int64(len(content)),
			ranges: []*store.Range{nil},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
			},
			err: fs_db.ErrInvalidRange,
		},
		{
			name: "negative offset",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: -1, Length: 1},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
			},
			err: fs_db.ErrInvalidRange,
		},
		{
			name: "offset beyond size",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: int64(len(content)) + 1, Length: 1},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
			},
			err: fs_db.ErrInvalidRange,
		},
		{
			name: "validation happens before partial delivery",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: 0, Length: 1},
				{Offset: -1, Length: 1},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
			},
			err: fs_db.ErrInvalidRange,
		},
		{
			name: "seek error",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: 1, Length: 1},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
				td.r.EXPECT().
					Seek(int64(1), io.SeekStart).
					Return(int64(0), assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "read error",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: 1, Length: 2},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
				td.r.EXPECT().
					Seek(int64(1), io.SeekStart).
					Return(int64(1), nil)
				td.r.EXPECT().
					Read(gomock.Any()).
					Return(0, assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "send error",
			size: int64(len(content)),
			ranges: []*store.Range{
				{Offset: 1, Length: 2},
			},
			prepare: func(td *testDeps) {
				expectRangeCursor(td)
				td.r.EXPECT().
					Seek(int64(1), io.SeekStart).
					Return(int64(1), nil)
				td.r.EXPECT().
					Read(gomock.Any()).
					Return(2, nil)
				td.g2Stream.EXPECT().
					Send(gomock.Any()).
					Return(assert.AnError)
			},
			err: assert.AnError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			td := newTestDeps(t)
			tc.prepare(td)

			err := sendRanges(td.g2Stream, tc.size, td.r, tc.ranges)
			require.ErrorIs(t, err, tc.err)
		})
	}
}

func Test_sendLegacyChunk(t *testing.T) {
	t.Parallel()

	const (
		zero int64 = iota
		offset
		content = "content"
	)

	for _, tc := range []struct {
		name    string
		prepare func(td *testDeps)
		err     error
	}{
		{
			name: "success",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Read(gomock.Any()).
					DoAndReturn(func(p []byte) (int, error) {
						copy(p, content)

						return len(content), nil
					})

				td.g2Stream.EXPECT().
					Send(&store.GetFileV2Response{
						Data: &store.GetFileV2Response_Chunk{
							Chunk: []byte(content),
						},
					}).
					Return(nil)
			},
		},
		{
			name: "success with seek and eof",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Seek(offset, io.SeekStart).
					Return(offset, nil)

				td.r.EXPECT().
					Read(gomock.Any()).
					Return(0, io.EOF)
			},
		},
		{
			name: "seek error",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(zero, assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "read error",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Read(gomock.Any()).
					Return(0, assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "send error",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Read(gomock.Any()).
					Return(1, nil)

				td.g2Stream.EXPECT().
					Send(gomock.Any()).
					Return(assert.AnError)
			},
			err: assert.AnError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			td := newTestDeps(t)
			tc.prepare(td)

			var position model.Position
			position.SetEnd(int64(len(content)))

			pos := &store.Seek{}
			switch tc.name {
			case "success with seek and eof":
				pos = &store.Seek{
					Offset: offset,
					Dir:    store.Seek_SeekStart,
				}
			case "seek error":
				pos = &store.Seek{
					Offset: offset,
					Dir:    store.Seek_SeekCurrent,
				}
			}

			err := sendLegacyChunk(td.g2Stream, &position, td.r, pos)
			require.ErrorIs(t, err, tc.err)
		})
	}
}

func Test_getSize(t *testing.T) {
	t.Parallel()

	const (
		zero int64 = iota
		size
	)

	for _, tc := range []struct {
		name    string
		prepare prepareFunc
		size    int64
		err     error
	}{
		{
			name: "success",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Seek(zero, io.SeekEnd).
					Return(size, nil)

				td.r.EXPECT().
					Seek(zero, io.SeekStart).
					Return(zero, nil)
			},
			size: size,
		},
		{
			name: "Seek end error",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(zero, assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "Seek start error",
			prepare: func(td *testDeps) {
				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(size, nil)

				td.r.EXPECT().
					Seek(gomock.Any(), gomock.Any()).
					Return(zero, assert.AnError)
			},
			err: assert.AnError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			td := newTestDeps(t)
			tc.prepare(td)

			s, err := getSize(td.r)

			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.size, s)
		})
	}
}

func expectOpen(td *testDeps, key, content string) {
	td.g2Stream.EXPECT().
		Context().
		Return(context.Background())

	td.g2Stream.EXPECT().
		Recv().
		Return(&store.GetFileV2Request{
			Data: &store.GetFileV2Request_Header{
				Header: &store.FileHeader{
					Key: key,
				},
			},
		}, nil)

	td.suc.EXPECT().
		Get(gomock.Any(), key).
		Return(td.r, nil)

	td.r.EXPECT().
		Close().
		Return(nil)

	td.r.EXPECT().
		Seek(int64(0), io.SeekEnd).
		Return(int64(len(content)), nil)

	td.r.EXPECT().
		Seek(int64(0), io.SeekStart).
		Return(int64(0), nil)
}

func expectSendSize(td *testDeps, contentLen int) {
	td.g2Stream.EXPECT().
		Send(&store.GetFileV2Response{
			Data: &store.GetFileV2Response_Size{
				Size: int64(contentLen),
			},
		}).
		Return(nil)
}

func expectRangeCursor(td *testDeps) {
	expectRangeCursorAt(td, 0)
}

func expectRangeCursorAt(td *testDeps, cursor int64) {
	td.r.EXPECT().
		Seek(int64(0), io.SeekCurrent).
		Return(cursor, nil)
	td.r.EXPECT().
		Seek(cursor, io.SeekStart).
		Return(cursor, nil)
}

func expectRangeRead(td *testDeps, rangeIdx int, offset int64, data string) {
	td.r.EXPECT().
		Seek(offset, io.SeekStart).
		Return(offset, nil)

	td.r.EXPECT().
		Read(gomock.Any()).
		DoAndReturn(func(p []byte) (int, error) {
			copy(p, data)

			return len(data), nil
		})

	td.g2Stream.EXPECT().
		Send(&store.GetFileV2Response{
			Data: &store.GetFileV2Response_RangeChunk{
				RangeChunk: &store.RangeChunk{
					Range: uint32(rangeIdx),
					Chunk: []byte(data),
				},
			},
		}).
		Return(nil)
}
