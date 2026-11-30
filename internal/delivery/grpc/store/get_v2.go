package store

import (
	"errors"
	"fmt"
	"io"

	errorsAdapter "github.com/glebziz/fs_db/internal/adapter/errors"
	"github.com/glebziz/fs_db/internal/adapter/seek_direction"
	"github.com/glebziz/fs_db/internal/model"
	store "github.com/glebziz/fs_db/internal/proto"
)

func (i *Service) GetFileV2(stream store.StoreV1_GetFileV2Server) error {
	req, err := stream.Recv()
	if err != nil {
		return errorsAdapter.Error(fmt.Errorf("stream recv: %w", err))
	}

	// The whole request group is served from one opened file view, so
	// every fragment observes the same confirmed file version and a
	// concurrent overwrite cannot interleave half of a new content.
	content, err := i.sUsecase.Get(stream.Context(), req.GetHeader().GetKey())
	if err != nil {
		return errorsAdapter.Error(fmt.Errorf("store usecase get: %w", err))
	}
	// Closing releases the file handle on every exit: normal
	// completion, error, or client cancellation.
	defer content.Close()

	size, err := getSize(content)
	if err != nil {
		return errorsAdapter.Error(fmt.Errorf("get size: %w", err))
	}

	err = stream.Send(&store.GetFileV2Response{
		Data: &store.GetFileV2Response_Size{
			Size: size,
		},
	})
	if err != nil {
		return errorsAdapter.Error(fmt.Errorf("send size: %w", err))
	}

	if err = serveContent(stream, size, content); err != nil {
		return errorsAdapter.Error(err)
	}

	return nil
}

// serveContent dispatches each incoming request to either the legacy
// single-cursor read or the grouped range read. The legacy cursor is
// kept across requests; range reads use absolute offsets and do not
// move it.
func serveContent(stream store.StoreV1_GetFileV2Server, size int64, content model.ReadSeekCloser) error {
	var position model.Position
	position.SetEnd(size)

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return fmt.Errorf("stream recv: %w", err)
		}

		if r := req.GetRanges(); r != nil {
			if err = sendRanges(stream, size, content, r.GetRanges()); err != nil {
				return fmt.Errorf("send ranges: %w", err)
			}
			continue
		}

		if req.GetPos() == nil {
			return fmt.Errorf("unexpected request: %w", model.ErrInvalidRange)
		}

		if err = sendLegacyChunk(stream, &position, content, req.GetPos()); err != nil {
			return fmt.Errorf("send content: %w", err)
		}
	}
}

// sendRanges delivers exactly the requested intervals.
//
// All fragments are validated and resolved before any chunk is sent, so
// an invalid range fails the whole group with no partial result. Only
// bytes inside the resolved intervals are transmitted; intervals past
// the file end are clamped to the size, and zero-length intervals do
// not trigger any read.
func sendRanges(stream store.StoreV1_GetFileV2Server, size int64, content model.ReadSeekCloser, ranges []*store.Range) error {
	// Save and restore the legacy cursor so absolute range reads never
	// disturb subsequent cursor-based requests.
	cursor, err := content.Seek(0, io.SeekCurrent)
	if err != nil {
		return fmt.Errorf("get cursor: %w", err)
	}
	defer func() {
		_, _ = content.Seek(cursor, io.SeekStart)
	}()

	reqRanges := make([]model.Range, 0, len(ranges))
	for _, r := range ranges {
		if r == nil {
			return fmt.Errorf("nil range: %w", model.ErrInvalidRange)
		}
		reqRanges = append(reqRanges, model.Range{
			Offset: r.GetOffset(),
			Length: r.GetLength(),
		})
	}

	// All fragments are validated and resolved before any chunk is
	// sent, so an invalid range fails the whole group with no partial
	// result. Only bytes inside the resolved intervals are transmitted;
	// intervals past the file end are clamped to the size, and
	// zero-length intervals do not trigger any read.
	resolved, err := model.ResolveRanges(reqRanges, size)
	if err != nil {
		return err
	}

	chunk := make([]byte, store.ChunkSize_MAX)
	for i, r := range resolved {
		// An empty (or fully clamped) interval sends nothing and never
		// seeks or reads.
		if r.Length == 0 {
			continue
		}

		var (
			remaining = r.Length
			offset    = r.Offset
		)

		if _, err = content.Seek(offset, io.SeekStart); err != nil {
			return fmt.Errorf("seek range %d: %w", i, err)
		}
		if i > int(model.MaxRanges) {
			return fmt.Errorf("range index %d: %w", i, model.ErrInvalidRange)
		}
		rangeIdx := uint32(i)
		for remaining > 0 {
			n, readErr := content.Read(chunk[:min(remaining, int64(len(chunk)))])
			if n > 0 {
				sendErr := stream.Send(&store.GetFileV2Response{
					Data: &store.GetFileV2Response_RangeChunk{
						RangeChunk: &store.RangeChunk{
							Range: rangeIdx,
							Chunk: chunk[:n],
						},
					},
				})
				if sendErr != nil {
					return fmt.Errorf("stream range chunk send: %w", sendErr)
				}

				offset += int64(n)
				remaining -= int64(n)
			}

			if readErr == nil {
				continue
			}
			if errors.Is(readErr, io.EOF) && remaining == 0 {
				break
			}

			// The resolved interval is bounded by the real file size,
			// so an unfulfilled EOF means the view changed underneath
			// us rather than a normal end of range.
			return fmt.Errorf("read range %d at %d: %w", i, offset, readErr)
		}
	}

	return nil
}

// sendLegacyChunk keeps the pre-range protocol behaviour: seek to the
// requested position and stream one bounded chunk from the shared
// cursor, which is advanced by the number of delivered bytes.
func sendLegacyChunk(stream store.StoreV1_GetFileV2Server, position *model.Position, content model.ReadSeekCloser, pos *store.Seek) error {
	seek := model.NewSeek(pos.GetOffset(), seek_direction.ConvertToWhence(pos.GetDir()))
	if position.NeedSeek(seek) {
		if err := position.Seek(seek); err != nil {
			return fmt.Errorf("position seek: %w", err)
		}
		if _, err := seek.Apply(content); err != nil {
			return fmt.Errorf("seek apply: %w", err)
		}
	}

	chunk := make([]byte, store.ChunkSize_MAX)
	n, err := content.Read(chunk)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}

	err = stream.Send(&store.GetFileV2Response{
		Data: &store.GetFileV2Response_Chunk{
			Chunk: chunk[:n],
		},
	})
	if err != nil {
		return fmt.Errorf("stream chunk send: %w", err)
	}

	_ = position.Seek(model.Seek{
		Pos: int64(n),
		Dir: model.SeekCurrent,
	})

	return nil
}

func getSize(s io.Seeker) (int64, error) {
	size, err := s.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, fmt.Errorf("seek end: %w", err)
	}

	_, err = s.Seek(0, io.SeekStart)
	if err != nil {
		return 0, fmt.Errorf("seek start: %w", err)
	}

	return size, nil
}
