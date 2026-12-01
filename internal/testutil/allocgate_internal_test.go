package testutil

import (
	"slices"
	"testing"
)

// Every fixture must meet both ceilings: one fixture over either ceiling
// fails the gate however many others pass.
func TestViolations_HoldEveryFixtureToBothCeilings(t *testing.T) {
	t.Parallel()
	g := AllocGate{Name: "Commit", Allocs: 105, Bytes: 284_160}
	ok1 := gateSample{fixture: "seed 1", allocs: 100, bytes: 260_000}
	ok2 := gateSample{fixture: "seed 2", allocs: 97, bytes: 261_000}
	cases := []struct {
		name    string
		samples []gateSample
		want    []string
	}{
		{
			name:    "exactly at both ceilings",
			samples: []gateSample{ok1, ok2, {fixture: "seed 75", allocs: 105, bytes: 284_160}},
		},
		{
			name:    "one fixture over the allocation ceiling",
			samples: []gateSample{ok1, ok2, {fixture: "seed 75", allocs: 106, bytes: 260_000}},
			want:    []string{"Commit (seed 75): 106 allocations per run, ceiling 105"},
		},
		{
			name:    "one fixture over the byte ceiling",
			samples: []gateSample{ok1, ok2, {fixture: "seed 75", allocs: 100, bytes: 284_161}},
			want:    []string{"Commit (seed 75): 284161 bytes allocated per run, ceiling 284160"},
		},
		{
			name:    "a violation before passing fixtures",
			samples: []gateSample{{fixture: "seed 1", allocs: 106, bytes: 260_000}, ok2, {fixture: "seed 75", allocs: 105, bytes: 284_160}},
			want:    []string{"Commit (seed 1): 106 allocations per run, ceiling 105"},
		},
		{
			name:    "an unseeded fixture over both ceilings",
			samples: []gateSample{{allocs: 110, bytes: 290_000}},
			want: []string{
				"Commit: 110 allocations per run, ceiling 105",
				"Commit: 290000 bytes allocated per run, ceiling 284160",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := violations(g, tc.samples); !slices.Equal(got, tc.want) {
				t.Errorf("violations = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDistribution_ReportsMinimumMedianAndMaximum(t *testing.T) {
	t.Parallel()
	samples := func(figures ...float64) []gateSample {
		out := make([]gateSample, 0, len(figures))
		for _, f := range figures {
			out = append(out, gateSample{allocs: f})
		}
		return out
	}
	tests := []struct {
		name    string
		samples []gateSample
		want    string
	}{
		{name: "no samples", want: "none"},
		{name: "odd count", samples: samples(97, 93, 100), want: "min 93, median 97, max 100; [97 93 100]"},
		{name: "even count", samples: samples(100, 97, 93, 94), want: "min 93, median 95.5, max 100; [100 97 93 94]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := distribution(tt.samples); got != tt.want {
				t.Errorf("distribution = %q, want %q", got, tt.want)
			}
		})
	}
}
