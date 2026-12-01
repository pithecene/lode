package inspect_test

import (
	"context"
	"fmt"

	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
)

// A caller reports the listing as unknown until it returns, and tells a
// finished scan apart from a healthy dataset.
func ExampleWithProgress() {
	ctx := context.Background()
	store := lode.NewMemory()
	ds, err := lode.Open(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
	if err != nil {
		fmt.Println(err)
		return
	}
	if _, err := ds.Write(ctx, lode.R(lode.D{"day": "2026-11-30"}), nil); err != nil {
		fmt.Println(err)
		return
	}

	report, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "events",
		inspect.WithProgress(func(e inspect.ProgressEvent) {
			switch {
			case e.Kind == inspect.EventProgress && e.Step == inspect.StepListedKeys && e.Total == inspect.UnknownTotal:
				fmt.Println("listing keys")
			case e.Kind == inspect.EventProgress && e.Step == inspect.StepListedKeys:
				fmt.Printf("listed %d keys\n", e.Done)
			case e.Kind == inspect.EventFinished:
				fmt.Println("scan", e.Status)
			}
		}))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("healthy:", report.Healthy())
	// Output:
	// listing keys
	// listed 4 keys
	// scan completed
	// healthy: true
}
