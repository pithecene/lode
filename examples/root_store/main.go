// Example: A Filesystem Store Opened Through an os.Root
//
// This example demonstrates a filesystem store that resolves every key through a directory that
// the caller holds open:
//   - os.OpenRoot holds the directory, and the caller closes it after the store's last use
//   - lode.NewFSRoot opens the store, and lode.Use hands that store to a root
//   - a rename of the directory's path after the store opens leaves every write in the directory
//     that the root opened
//
// Run with: go run ./examples/root_store
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/pithecene/lode/lode"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	ctx := context.Background()

	parent, err := os.MkdirTemp("", "lode-root-store-*")
	if err != nil {
		return fmt.Errorf("create parent directory: %w", err)
	}
	defer func() { err = errors.Join(err, os.RemoveAll(parent)) }()
	dir := filepath.Join(parent, "store")
	if err := os.Mkdir(dir, 0o755); err != nil {
		return fmt.Errorf("create store directory: %w", err)
	}

	// The root holds the directory for as long as the store is in use.
	held, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open root: %w", err)
	}
	defer func() { err = errors.Join(err, held.Close()) }()
	store, err := lode.NewFSRoot(held)
	if err != nil {
		if errors.Is(err, lode.ErrRootStoreUnsupported) {
			fmt.Println("This platform opens no filesystem store through an os.Root.")
			return nil
		}
		return fmt.Errorf("open store: %w", err)
	}

	// The path now names another directory; the store keeps the one it opened.
	moved := filepath.Join(parent, "moved")
	if err := os.Rename(dir, moved); err != nil {
		return fmt.Errorf("move store directory: %w", err)
	}

	ds, err := lode.Open(lode.Use(store)).Blobs(ctx, "notes")
	if err != nil {
		return fmt.Errorf("open dataset: %w", err)
	}
	snapshot, err := ds.Write(ctx, []byte("held"), lode.D{"source": "root-store"})
	if err != nil {
		return fmt.Errorf("write: %w", err)
	}
	data, err := ds.Read(ctx, snapshot.ID)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	keys, err := store.List(ctx, "")
	if err != nil {
		return fmt.Errorf("list: %w", err)
	}
	fmt.Printf("Read %q from snapshot %s; the moved directory holds %d objects.\n", data, snapshot.ID, len(keys))
	return nil
}
