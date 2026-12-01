package maintain

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/pithecene/lode/internal/history"
)

// An activation commit of uncertain outcome finishes failed even when a
// cancellation caused it. The history engine returns both causes together
// (internal/history TestAdvanceKeepsCancellationBesideALateReadError).
func TestMigrationStatus_UncertaintyOutranksCancellation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want Status
	}{
		{"success", nil, StatusCompleted},
		{"cancellation", fmt.Errorf("scan: %w", context.Canceled), StatusCanceled},
		{"deadline", context.DeadlineExceeded, StatusCanceled},
		{"failure", errors.New("store unavailable"), StatusFailed},
		{"uncertain", history.ErrManifestUncertain, StatusFailed},
		{"uncertain and canceled", errors.Join(history.ErrManifestUncertain, context.Canceled), StatusFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := migrationStatus(tc.err); got != tc.want {
				t.Fatalf("migrationStatus(%v) = %s, want %s", tc.err, got, tc.want)
			}
		})
	}
}
