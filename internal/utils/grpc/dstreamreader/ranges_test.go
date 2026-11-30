package dstreamreader_test

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/glebziz/fs_db/internal/model"
	"github.com/glebziz/fs_db/internal/utils/grpc/dstreamreader"
	mock_dstreamreader "github.com/glebziz/fs_db/internal/utils/grpc/dstreamreader/mocks"
)

func TestRangeReader_Read(t *testing.T) {
	t.Parallel()

	const content = "0123456789"

	for _, tc := range []struct {
		name     string
		ranges   []model.Range
		prepare  func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest])
		expected string
		err      error
	}{
		{
			name: "success multiple ranges in one request",
			ranges: []model.Range{
				{Offset: 0, Length: 3},
				{Offset: 5, Length: 2},
			},
			expected: content[:3] + content[5:7],
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)

				expectRangeChunk(ctrl, stream, 0, content[:3])
				expectRangeChunk(ctrl, stream, 1, content[5:7])
			},
		},
		{
			name: "range split into several chunks",
			ranges: []model.Range{
				{Offset: 0, Length: 5},
			},
			expected: content[:5],
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)

				expectRangeChunk(ctrl, stream, 0, content[:2])
				expectRangeChunk(ctrl, stream, 0, content[2:5])
			},
		},
		{
			name: "zero length ranges do not touch the stream",
			ranges: []model.Range{
				{Offset: 0, Length: 0},
				{Offset: 10, Length: 0},
			},
			expected: "",
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				// No bytes requested: the reader finishes locally and
				// must never open a stream exchange.
			},
		},
		{
			name:     "no ranges ends immediately",
			ranges:   nil,
			expected: "",
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				// Empty request: no Send and no Recv.
			},
		},
		{
			name: "empty range between data ranges",
			ranges: []model.Range{
				{Offset: 0, Length: 1},
				{Offset: 3, Length: 0},
				{Offset: 8, Length: 1},
			},
			expected: string(content[0]) + string(content[8]),
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)

				expectRangeChunk(ctrl, stream, 0, content[:1])
				expectRangeChunk(ctrl, stream, 2, content[8:9])
			},
		},
		{
			name: "send error",
			ranges: []model.Range{
				{Offset: 0, Length: 1},
			},
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "recv error",
			ranges: []model.Range{
				{Offset: 0, Length: 1},
			},
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)
				stream.EXPECT().
					Recv().
					Return(nil, assert.AnError)
			},
			err: assert.AnError,
		},
		{
			name: "response without range chunk",
			ranges: []model.Range{
				{Offset: 0, Length: 1},
			},
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)

				resp := mock_dstreamreader.NewMockRangeResponse(ctrl)
				resp.EXPECT().
					GetRangeChunk().
					Return(nil)
				stream.EXPECT().
					Recv().
					Return(resp, nil)
			},
			err: dstreamreader.ErrUnexpectedResponse,
		},
		{
			name: "out of order range index",
			ranges: []model.Range{
				{Offset: 0, Length: 1},
				{Offset: 2, Length: 1},
			},
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)

				chunk := mock_dstreamreader.NewMockRangeChunk(ctrl)
				chunk.EXPECT().
					GetRange().
					Return(uint32(1))

				resp := mock_dstreamreader.NewMockRangeResponse(ctrl)
				resp.EXPECT().
					GetRangeChunk().
					Return(chunk)

				stream.EXPECT().
					Recv().
					Return(resp, nil)
			},
			err: dstreamreader.ErrRangeChunkOrder,
		},
		{
			name: "chunk larger than requested",
			ranges: []model.Range{
				{Offset: 0, Length: 1},
			},
			prepare: func(ctrl *gomock.Controller, stream *mock_dstreamreader.MockRangeStream[*TestRequest]) {
				stream.EXPECT().
					Send(gomock.Any()).
					Return(nil)

				expectRangeChunk(ctrl, stream, 0, content[:3])
			},
			err: dstreamreader.ErrRangeChunkOverflow,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			stream := mock_dstreamreader.NewMockRangeStream[*TestRequest](ctrl)
			tc.prepare(ctrl, stream)

			r := dstreamreader.NewRangeReader(stream, func(ranges []model.Range) *TestRequest {
				return &TestRequest{}
			}, tc.ranges)

			var got []byte
			buf := make([]byte, 2)
			for {
				n, err := r.Read(buf)
				got = append(got, buf[:n]...)
				if err == io.EOF {
					break
				}
				if err != nil {
					require.ErrorIs(t, err, tc.err)
					return
				}
			}

			require.Equal(t, tc.expected, string(got))
		})
	}
}

func TestRangeReader_ReadAfterClose(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	stream := mock_dstreamreader.NewMockRangeStream[*TestRequest](ctrl)

	r := dstreamreader.NewRangeReader(stream, func(ranges []model.Range) *TestRequest {
		return &TestRequest{}
	}, []model.Range{{Offset: 0, Length: 1}})

	closer, ok := r.(interface{ Close() error })
	require.True(t, ok)
	require.NoError(t, closer.Close())

	_, err := r.Read(make([]byte, 1))
	require.ErrorIs(t, err, dstreamreader.ErrRangeReaderClosed)
}

func expectRangeChunk(
	ctrl *gomock.Controller,
	stream *mock_dstreamreader.MockRangeStream[*TestRequest],
	idx uint32,
	data string,
) {
	chunk := mock_dstreamreader.NewMockRangeChunk(ctrl)
	chunk.EXPECT().
		GetRange().
		Return(idx)
	chunk.EXPECT().
		GetChunk().
		Return([]byte(data))

	resp := mock_dstreamreader.NewMockRangeResponse(ctrl)
	resp.EXPECT().
		GetRangeChunk().
		Return(chunk)

	stream.EXPECT().
		Recv().
		Return(resp, nil)
}
