package db

import (
	"context"
	"fmt"
	"io"

	"github.com/glebziz/fs_db"
	"github.com/glebziz/fs_db/internal/adapter/errors"
	"github.com/glebziz/fs_db/internal/model"
	store "github.com/glebziz/fs_db/internal/proto"
	"github.com/glebziz/fs_db/internal/utils/grpc/dstreamreader"
)

func (db *db) OpenRanges(ctx context.Context, key string, ranges []fs_db.Range) (io.ReadCloser, error) {
	stream, err := db.client.GetFileV2(ctx)
	if err != nil {
		return nil, fmt.Errorf("get file v2: %w", errors.ClientError(err))
	}

	err = stream.Send(&store.GetFileV2Request{
		Data: &store.GetFileV2Request_Header{
			Header: &store.FileHeader{
				Key: key,
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("send header: %w", errors.ClientError(err))
	}

	resp, err := stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("recv size: %w", errors.ClientError(err))
	}
	sizeResp, ok := resp.GetData().(*store.GetFileV2Response_Size)
	if !ok {
		return nil, fmt.Errorf("recv size: unexpected first response: %w", fs_db.ErrUnknown)
	}
	size := sizeResp.Size

	// Resolve against the authoritative file size the server just
	// announced. Clamping happens here (and again, deterministically, on
	// the server) so the reader knows exactly how many bytes will arrive
	// and can return io.EOF locally instead of blocking on a stream that
	// has no more chunks. Validation runs before any data is read, so an
	// invalid fragment fails the whole request with no partial output.
	resolved, err := model.ResolveRanges(ranges, size)
	if err != nil {
		return nil, fmt.Errorf("resolve ranges: %w", err)
	}
	reqRanges := make([]model.Range, len(resolved))
	for i, r := range resolved {
		reqRanges[i] = r.Range
	}

	rs := rangeStream{stream: stream}
	reader := dstreamreader.NewRangeReader(rs, func(reqRanges []model.Range) *store.GetFileV2Request {
		pbRanges := make([]*store.Range, 0, len(reqRanges))
		for _, r := range reqRanges {
			pbRanges = append(pbRanges, &store.Range{
				Offset: r.Offset,
				Length: r.Length,
			})
		}
		return &store.GetFileV2Request{
			Data: &store.GetFileV2Request_Ranges{
				Ranges: &store.Ranges{
					Ranges: pbRanges,
				},
			},
		}
	}, reqRanges)

	return &rangeReadCloser{
		Reader: reader,
		stream: rs,
	}, nil
}
