package maintain_test

import (
	"context"
	"fmt"

	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/maintain"
)

// A dry run's writing steps count what a live run would create; only a live
// run's counts are confirmed writes.
func ExampleWithProgress() {
	ctx := context.Background()
	store := lode.NewMemory()
	ds, err := lode.Open(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D]())
	if err != nil {
		fmt.Println(err)
		return
	}
	if _, err := ds.Write(ctx, lode.R(lode.D{"n": 1}), nil); err != nil {
		fmt.Println(err)
		return
	}

	report, err := maintain.MigrateIndexFirst(ctx, lode.Use[lode.Store](store), "events", maintain.WithDryRun(),
		maintain.WithProgress(func(e maintain.ProgressEvent) {
			switch {
			case e.Kind == maintain.EventPhaseStarted && !e.DryRun:
				fmt.Println("writing:", e.Phase)
			case e.Kind == maintain.EventPhaseStarted:
				fmt.Println("planning:", e.Phase)
			case e.Kind == maintain.EventFinished:
				fmt.Println("migration", e.Status)
			}
		}))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("already migrated:", report.AlreadyMigrated)
	// Output:
	// planning: discovery
	// planning: metadata
	// planning: reconciliation
	// planning: settle-expiries
	// migration completed
	// already migrated: true
}
