package repair

import (
	"math"
	"testing"
	"time"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// makePoints is a test helper that builds a []fetcher.DataPoint from a flat
// list of values. Timestamps are spaced 1 minute apart starting at a fixed
// epoch. A value of math.NaN() means IsGap=true (placeholder).
func makePoints(values ...float64) []fetcher.DataPoint {
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	out := make([]fetcher.DataPoint, len(values))
	for i, v := range values {
		isGap := math.IsNaN(v)
		val := v
		if isGap {
			val = 0
		}
		out[i] = fetcher.DataPoint{
			Timestamp: base.Add(time.Duration(i) * time.Minute),
			Value:     val,
			IsGap:     isGap,
		}
	}
	return out
}

var nan = math.NaN()

// ---------------------------------------------------------------------------
// LinearInterpolation tests
// ---------------------------------------------------------------------------

func TestLinearInterpolation(t *testing.T) {
	// NOTE: table-driven test — each row is an independent scenario with its
	// own input and expected output. Adding a new edge case is as simple as
	// adding a new struct literal to the table below.
	tests := []struct {
		name       string
		input      []float64 // NaN marks gap points
		wantValues []float64 // expected Values after repair
		wantGaps   []bool    // expected IsGap after repair
	}{
		{
			name:       "no gaps",
			input:      []float64{1, 2, 3},
			wantValues: []float64{1, 2, 3},
			wantGaps:   []bool{false, false, false},
		},
		{
			name:       "single middle gap",
			input:      []float64{0, nan, 2},
			wantValues: []float64{0, 1, 2},
			wantGaps:   []bool{false, false, false},
		},
		{
			name:       "two consecutive middle gaps",
			input:      []float64{0, nan, nan, 3},
			wantValues: []float64{0, 1, 2, 3},
			wantGaps:   []bool{false, false, false, false},
		},
		{
			name:       "leading gap cannot be interpolated",
			input:      []float64{nan, 1, 2},
			wantValues: []float64{0, 1, 2},    // gap value stays 0
			wantGaps:   []bool{true, false, false}, // leading gap stays true
		},
		{
			name:       "trailing gap cannot be interpolated",
			input:      []float64{1, 2, nan},
			wantValues: []float64{1, 2, 0},
			wantGaps:   []bool{false, false, true},
		},
	}

	alg := &LinearInterpolation{}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pts := makePoints(tc.input...)
			got, err := alg.Repair(pts)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			for i := range got {
				if got[i].IsGap != tc.wantGaps[i] {
					t.Errorf("[%d] IsGap=%v, want %v", i, got[i].IsGap, tc.wantGaps[i])
				}
				if !tc.wantGaps[i] {
					if math.Abs(got[i].Value-tc.wantValues[i]) > 1e-9 {
						t.Errorf("[%d] Value=%.6f, want %.6f", i, got[i].Value, tc.wantValues[i])
					}
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// MeanSubstitution tests
// ---------------------------------------------------------------------------

func TestMeanSubstitution(t *testing.T) {
	tests := []struct {
		name      string
		input     []float64
		wantMean  float64
		wantError bool
	}{
		{
			name:     "single gap",
			input:    []float64{2, nan, 4},
			wantMean: 3.0, // mean of {2, 4}
		},
		{
			name:     "multiple gaps",
			input:    []float64{10, nan, nan, 20},
			wantMean: 15.0, // mean of {10, 20}
		},
		{
			name:      "all gaps — error expected",
			input:     []float64{nan, nan},
			wantError: true,
		},
	}

	alg := &MeanSubstitution{}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pts := makePoints(tc.input...)
			got, err := alg.Repair(pts)
			if tc.wantError {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			for i, p := range got {
				if p.IsGap {
					t.Errorf("[%d] IsGap=true after repair", i)
				}
				if tc.input[i] != tc.input[i] { // NaN check — input was a gap
					if math.Abs(p.Value-tc.wantMean) > 1e-9 {
						t.Errorf("[%d] gap value=%.6f, want mean=%.6f", i, p.Value, tc.wantMean)
					}
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// ForwardFill tests
// ---------------------------------------------------------------------------

func TestForwardFill(t *testing.T) {
	tests := []struct {
		name       string
		input      []float64
		wantValues []float64
		wantGaps   []bool
		wantError  bool
	}{
		{
			name:       "single gap",
			input:      []float64{5, nan, nan},
			wantValues: []float64{5, 5, 5},
			wantGaps:   []bool{false, false, false},
		},
		{
			name:       "leading gap stays as gap",
			input:      []float64{nan, 3, nan},
			wantValues: []float64{0, 3, 3},
			wantGaps:   []bool{true, false, false},
		},
		{
			name:      "all gaps — error expected",
			input:     []float64{nan, nan},
			wantError: true,
		},
	}

	alg := &ForwardFill{}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pts := makePoints(tc.input...)
			got, err := alg.Repair(pts)
			if tc.wantError {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			for i := range got {
				if got[i].IsGap != tc.wantGaps[i] {
					t.Errorf("[%d] IsGap=%v, want %v", i, got[i].IsGap, tc.wantGaps[i])
				}
				if !tc.wantGaps[i] {
					if math.Abs(got[i].Value-tc.wantValues[i]) > 1e-9 {
						t.Errorf("[%d] Value=%.4f, want %.4f", i, got[i].Value, tc.wantValues[i])
					}
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Registry tests
// ---------------------------------------------------------------------------

func TestRegistry(t *testing.T) {
	r := NewRegistry()
	r.Register(&LinearInterpolation{})
	r.Register(&MeanSubstitution{})

	// Known algorithm returns without error.
	if _, err := r.Get("linear"); err != nil {
		t.Errorf("Get(linear): unexpected error: %v", err)
	}

	// Unknown algorithm returns a descriptive error.
	if _, err := r.Get("unknown_algo"); err == nil {
		t.Error("Get(unknown_algo): expected error, got nil")
	}

	// Names returns all registered names.
	names := r.Names()
	if len(names) != 2 {
		t.Errorf("Names() returned %d entries, want 2", len(names))
	}
}
