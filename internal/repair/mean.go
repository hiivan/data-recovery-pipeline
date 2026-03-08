package repair

import (
	"fmt"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// MeanSubstitution fills every gap with the mean (arithmetic average) of all
// non-gap values in the series.
//
// This is the simplest possible repair strategy. It is unbiased (preserves the
// series mean) but introduces no temporal information — every gap gets the same
// value regardless of where it appears in the series. Use it when:
//   - Gaps are rare and small relative to the series length.
//   - The series has low autocorrelation (values are not strongly correlated
//     with their neighbours).
//
// For financial price series, mean substitution is generally inferior to linear
// interpolation because prices are highly autocorrelated. It is included here
// to illustrate the plugin pattern — swapping algorithms is a one-line change.
type MeanSubstitution struct{}

// Name returns the algorithm's identifier for use with the Registry.
func (m *MeanSubstitution) Name() string { return "mean" }

// Repair replaces every gap point's value with the mean of all non-gap values.
// Returns an error if the series contains no non-gap points (mean is undefined).
func (m *MeanSubstitution) Repair(points []fetcher.DataPoint) ([]fetcher.DataPoint, error) {
	// Pass 1: compute the mean of all non-gap values.
	var sum float64
	var count int
	for _, p := range points {
		if !p.IsGap {
			sum += p.Value
			count++
		}
	}
	if count == 0 {
		return nil, fmt.Errorf("mean substitution: series has no non-gap points; cannot compute mean")
	}
	mean := sum / float64(count)

	// Pass 2: fill gap points with the mean.
	out := copyPoints(points)
	for i := range out {
		if out[i].IsGap {
			out[i].Value = mean
			out[i].IsGap = false
		}
	}
	return out, nil
}
