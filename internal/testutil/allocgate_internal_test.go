package testutil

import "testing"

// A gate is judged by one sample that meets both ceilings, never by minima
// drawn from different samples.
func TestBestSample_KeepsAllocationsAndBytesPaired(t *testing.T) {
	t.Parallel()
	const maxAllocs, maxBytes = 105, 284_160
	cases := []struct {
		name    string
		samples []gateSample
		want    gateSample
		ok      bool
	}{
		{
			name:    "every sample breaks one ceiling",
			samples: []gateSample{{104, 285_000}, {106, 283_000}, {104, 285_000}, {106, 283_000}},
			want:    gateSample{104, 285_000},
			ok:      false,
		},
		{
			name:    "one sample meets both",
			samples: []gateSample{{104, 285_000}, {105, 284_000}, {106, 283_000}},
			want:    gateSample{105, 284_000},
			ok:      true,
		},
		{
			name:    "the fewest allocations among passing samples",
			samples: []gateSample{{100, 284_000}, {95, 284_100}, {97, 283_000}},
			want:    gateSample{95, 284_100},
			ok:      true,
		},
		{
			name:    "every sample breaks both ceilings",
			samples: []gateSample{{110, 290_000}, {108, 291_000}},
			want:    gateSample{108, 291_000},
			ok:      false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := bestSample(tc.samples, maxAllocs, maxBytes)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("bestSample = %+v, %t; want %+v, %t", got, ok, tc.want, tc.ok)
			}
		})
	}
}
