package datasetscan

import (
	"context"
	"sync"
)

// DefaultConcurrency is the default bounded worker limit for inspection and
// maintenance object fetches and repairs.
const DefaultConcurrency = 64

type parallelRunner[T any] struct {
	concurrency int
	fn          func(context.Context, int, T) error
}

func (r parallelRunner[T]) run(ctx context.Context, items []T) error {
	if len(items) == 0 {
		return nil
	}
	limit := r.concurrency
	if limit <= 0 {
		limit = DefaultConcurrency
	}
	workers := min(limit, len(items))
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
			if err := r.fn(workCtx, i, item); err != nil {
				recordErr(err)
			}
		})
	}
	wg.Wait()
	return firstErr
}

// RunParallel executes fn over items using at most concurrency workers,
// canceling remaining work on the first error and returning it.
func RunParallel[T any](
	ctx context.Context,
	concurrency int,
	items []T,
	fn func(context.Context, int, T) error,
) error {
	return parallelRunner[T]{concurrency: concurrency, fn: fn}.run(ctx, items)
}
