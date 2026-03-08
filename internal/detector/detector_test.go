package detector

import (
	"testing"
	"time"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// Table-driven tests are the idiomatic Go testing pattern.
// NOTE: Why table-driven tests?
//
//   - They co-locate the test cases (inputs + expected outputs) with the test
//     logic, making it easy to add new cases without duplicating boilerplate.
//   - Each case is named, so when a test fails the output identifies exactly
//     which scenario broke.
//   - The pattern scales well: one `for _, tc := range tests` loop handles
//     all cases with a single call to t.Run.

var t0 = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
var minute = time.Minute

func pt(offsetMinutes int, value float64, isGap bool) fetcher.DataPoint {
	return fetcher.DataPoint{
		Timestamp: t0.Add(time.Duration(offsetMinutes) * minute),
		Value:     value,
		Tags:      map[string]string{"asset": "BTC"},
		IsGap:     isGap,
	}
}

func TestDetectGaps(t *testing.T) {
	tests := []struct {
		name     string
		input    []fetcher.DataPoint
		interval time.Duration
		wantLen  int
		wantGaps int // how many points should have IsGap=true
	}{
		{
			name:     "no gaps",
			input:    []fetcher.DataPoint{pt(0, 1.0, false), pt(1, 2.0, false), pt(2, 3.0, false)},
			interval: minute,
			wantLen:  3,
			wantGaps: 0,
		},
		{
			name:     "single gap of one interval",
			input:    []fetcher.DataPoint{pt(0, 1.0, false), pt(2, 2.0, false)},
			interval: minute,
			wantLen:  3, // original 2 + 1 placeholder
			wantGaps: 1,
		},
		{
			name: "multi-interval gap",
			// Points at minute 0 and minute 5 — four slots missing (1,2,3,4).
			input:    []fetcher.DataPoint{pt(0, 1.0, false), pt(5, 2.0, false)},
			interval: minute,
			wantLen:  6, // 2 original + 4 placeholders
			wantGaps: 4,
		},
		{
			name:     "fewer than two points",
			input:    []fetcher.DataPoint{pt(0, 1.0, false)},
			interval: minute,
			wantLen:  1,
			wantGaps: 0,
		},
		{
			name:     "empty input",
			input:    []fetcher.DataPoint{},
			interval: minute,
			wantLen:  0,
			wantGaps: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := DetectGaps(tc.input, tc.interval)

			if len(got) != tc.wantLen {
				t.Errorf("len(got)=%d, want %d", len(got), tc.wantLen)
			}

			gaps := 0
			for _, p := range got {
				if p.IsGap {
					gaps++
				}
			}
			if gaps != tc.wantGaps {
				t.Errorf("gap count=%d, want %d", gaps, tc.wantGaps)
			}
		})
	}
}

func TestDetectGaps_PlaceholderTimestamps(t *testing.T) {
	// Verify that inserted placeholders have the correct timestamps.
	input := []fetcher.DataPoint{
		pt(0, 10.0, false),
		pt(3, 30.0, false),
	}
	got := DetectGaps(input, minute)

	// Expect: t+0, t+1 (gap), t+2 (gap), t+3
	if len(got) != 4 {
		t.Fatalf("expected 4 points, got %d", len(got))
	}
	for i, want := range []time.Time{
		t0.Add(0 * minute),
		t0.Add(1 * minute),
		t0.Add(2 * minute),
		t0.Add(3 * minute),
	} {
		if !got[i].Timestamp.Equal(want) {
			t.Errorf("point[%d].Timestamp=%v, want %v", i, got[i].Timestamp, want)
		}
	}
}

func TestDetectAnomalies(t *testing.T) {
	// Build a series of 30 points with value 100.0, then inject one outlier.
	points := make([]fetcher.DataPoint, 30)
	for i := range points {
		points[i] = fetcher.DataPoint{
			Timestamp: t0.Add(time.Duration(i) * minute),
			Value:     100.0,
			Tags:      map[string]string{"asset": "BTC"},
		}
	}
	// Inject a clear outlier at index 25: value 200 is far from the mean of 100.
	points[25].Value = 200.0

	got := DetectAnomalies(points, 2.0)

	if !got[25].IsGap {
		t.Errorf("expected point[25] (value=200) to be flagged as gap, but IsGap=false")
	}
	// The original value should be preserved.
	if got[25].Value != 200.0 {
		t.Errorf("expected original value 200.0 to be preserved, got %v", got[25].Value)
	}
	// No other points should be flagged (they are all 100.0 = the mean).
	for i, p := range got {
		if i == 25 {
			continue
		}
		if p.IsGap {
			t.Errorf("point[%d] unexpectedly flagged as gap", i)
		}
	}
}

func TestDetectAnomalies_NoAnomalies(t *testing.T) {
	// A perfectly flat series should produce zero flagged points.
	points := make([]fetcher.DataPoint, 50)
	for i := range points {
		points[i] = fetcher.DataPoint{
			Timestamp: t0.Add(time.Duration(i) * minute),
			Value:     42.0,
		}
	}
	got := DetectAnomalies(points, 2.0)
	for i, p := range got {
		if p.IsGap {
			t.Errorf("flat series: point[%d] unexpectedly flagged", i)
		}
	}
}

func TestDetectAnomalies_ShrinkingWindow(t *testing.T) {
	// The first 19 points use a shrinking window. Ensure the function does not
	// panic and that an early outlier is still detected.
	//
	// Mathematical note: for a window of n points where n-1 are constant and one
	// is an outlier, the z-score of the outlier equals sqrt(n-1). With n=5,
	// z = sqrt(4) = 2.0. We use threshold 1.5 so that z=2.0 > 1.5 is satisfied.
	points := make([]fetcher.DataPoint, 5)
	for i := range points {
		points[i] = fetcher.DataPoint{
			Timestamp: t0.Add(time.Duration(i) * minute),
			Value:     10.0,
		}
	}
	// Outlier at index 4.
	points[4].Value = 1000.0

	got := DetectAnomalies(points, 1.5)
	if !got[4].IsGap {
		t.Errorf("expected early outlier at index 4 to be flagged (z=2.0, threshold=1.5)")
	}
}
