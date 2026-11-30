package db

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/glebziz/fs_db"
	storeSvc "github.com/glebziz/fs_db/internal/delivery/grpc/store"
	"github.com/glebziz/fs_db/internal/model"
	pb "github.com/glebziz/fs_db/internal/proto"
)

// fakeStoreUseCase serves GetFileV2 from a real on-disk file so the
// whole gRPC stream path (seek, read, send) is exercised end to end.
type fakeStoreUseCase struct {
	dir string
}

func (f *fakeStoreUseCase) Set(_ context.Context, _ string, _ model.Contents) error {
	return nil
}

func (f *fakeStoreUseCase) Get(_ context.Context, key string) (model.ReadSeekCloser, error) {
	if key == "missing" {
		return nil, fs_db.ErrNotFound
	}
	return os.Open(filepath.Join(f.dir, key))
}

func (f *fakeStoreUseCase) GetKeys(_ context.Context) ([]string, error) {
	return nil, nil
}

func (f *fakeStoreUseCase) Delete(_ context.Context, _ string) error {
	return nil
}

type fakeTxUseCase struct{}

func (fakeTxUseCase) Begin(_ context.Context, _ model.TxIsoLevel) (string, error) {
	return "", nil
}
func (fakeTxUseCase) Commit(_ context.Context) error   { return nil }
func (fakeTxUseCase) Rollback(_ context.Context) error { return nil }

func newRangeTestDB(t *testing.T, files map[string]string) fs_db.DB {
	t.Helper()

	dir := t.TempDir()
	for name, data := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0o600))
	}

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterStoreV1Server(srv, storeSvc.New(&fakeStoreUseCase{dir: dir}, fakeTxUseCase{}))
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	d, err := newWithClient(pb.NewStoreV1Client(conn))
	require.NoError(t, err)
	return d
}

func TestDb_OpenRanges_GrpcEndToEnd(t *testing.T) {
	t.Parallel()

	const content = "0123456789abcdefghij"
	_db := newRangeTestDB(t, map[string]string{"k": content})

	t.Run("exact fragments in one view", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(context.Background(), "k", []fs_db.Range{
			{Offset: 0, Length: 3},
			{Offset: 10, Length: 2},
			{Offset: 18, Length: 50}, // clamped to end
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, r.Close()) })

		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, content[0:3]+content[10:12]+content[18:], string(got))
	})

	t.Run("zero length ranges produce no bytes", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(context.Background(), "k", []fs_db.Range{
			{Offset: 0, Length: 0},
			{Offset: 5, Length: 0},
		})
		require.NoError(t, err)

		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Empty(t, got)
		require.NoError(t, r.Close())
	})

	t.Run("invalid range surfaces typed error", func(t *testing.T) {
		t.Parallel()

		// The server announces the file size before any data, so the
		// client can validate eagerly and the whole request fails
		// before a single fragment is delivered.
		r, err := _db.OpenRanges(context.Background(), "k", []fs_db.Range{
			{Offset: int64(len(content)) + 1, Length: 1},
		})
		require.ErrorIs(t, err, fs_db.ErrInvalidRange)
		require.Nil(t, r)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()

		r, err := _db.OpenRanges(context.Background(), "missing", []fs_db.Range{{Offset: 0, Length: 1}})
		require.ErrorIs(t, err, fs_db.ErrNotFound)
		require.Nil(t, r)
	})
}
