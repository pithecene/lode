package testutil

import "testing"

func TestDistribution_ReportsMinimumMedianAndMaximum(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		figures []float64
		want    string
	}{
		{name: "no figures", want: "none"},
		{name: "odd count", figures: []float64{97, 93, 100}, want: "min 93, median 97, max 100; [97 93 100]"},
		{name: "even count", figures: []float64{100, 97, 93, 94}, want: "min 93, median 95.5, max 100; [100 97 93 94]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := distribution(tt.figures); got != tt.want {
				t.Errorf("distribution(%v) = %q, want %q", tt.figures, got, tt.want)
			}
		})
	}
}
