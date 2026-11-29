package datasetscan

import (
	"context"
	"sync"
)

// DefaultConcurrency is the default bounded worker limit for inspection and
// maintenance object fetches and repairs.
const DefaultConcurrency = 64

// RunParallel executes fn over items using at most concurrency workers,
// canceling remaining work on the first error and returning it.
func RunParallel[T any](
	ctx context.Context,
	concurrency int,
	items []T,
	fn func(context.Context, int, T) error,
) error {
	if len(items) == 0 {
		return nil
	}
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	workers := min(concurrency, len(items))
	if workers == 1 {
		for i, item := range items {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(ctx, i, item); err != nil {
				return err
			}
		}
		return nil
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	sem := make(chan struct{}, workers)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		mu.Unlock()
	}
	for i, item := range items {
		select {
		case sem <- struct{}{}:
		case <-workCtx.Done():
			recordErr(workCtx.Err())
		}
		mu.Lock()
		done := firstErr != nil
		mu.Unlock()
		if done {
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if err := fn(workCtx, i, item); err != nil {
				recordErr(err)
			}
		})
	}
	wg.Wait()
	return firstErr
}
