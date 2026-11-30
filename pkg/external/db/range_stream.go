package db

import (
	"fmt"

	"github.com/glebziz/fs_db/internal/adapter/errors"
	store "github.com/glebziz/fs_db/internal/proto"
	"github.com/glebziz/fs_db/internal/utils/grpc/dstreamreader"
)

// rangeStream adapts the generated bidirectional stream to the
// dstreamreader.RangeStream contract.
type rangeStream struct {
	stream store.StoreV1_GetFileV2Client
}

func (s rangeStream) Send(req *store.GetFileV2Request) error {
	if err := s.stream.Send(req); err != nil {
		return fmt.Errorf("send: %w", errors.ClientError(err))
	}
	return nil
}

func (s rangeStream) Recv() (dstreamreader.RangeResponse, error) {
	resp, err := s.stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("recv: %w", errors.ClientError(err))
	}
	return rangeResponse{resp}, nil
}

func (s rangeStream) CloseSend() error {
	return s.stream.CloseSend()
}

// rangeResponse narrows the proto oneof response to the range view.
type rangeResponse struct {
	resp *store.GetFileV2Response
}

func (r rangeResponse) GetRangeChunk() dstreamreader.RangeChunk {
	rc := r.resp.GetRangeChunk()
	if rc == nil {
		return nil
	}
	return rc
}
