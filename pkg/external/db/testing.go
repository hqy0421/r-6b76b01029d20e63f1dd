package db

import (
	store "github.com/glebziz/fs_db/internal/proto"
)

// newWithClient builds a db over an already established gRPC client.
// Used by tests that supply an in-memory connection.
func newWithClient(client store.StoreV1Client) (*db, error) {
	return &db{client: client}, nil
}
