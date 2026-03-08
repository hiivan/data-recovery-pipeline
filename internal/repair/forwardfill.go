package repair

import (
	"fmt"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// ForwardFill fills each gap by copying the most recently observed (last known)
// non-gap value forward into the gap.
//
// Also known as "last observation carried forward" (LOCF). It is widely used in
// financial time series because:
//   - Prices do not change until a new trade occurs. During a market halt or
//     thin trading period, the last traded price is the best available estimate.
//   - It requires only O(1) extra memory — no look-ahead into the series.
//
// Limitation: if the series begins with one or more gap points (no previous
// value to carry forward), those leading gaps cannot be filled and are returned
// unchanged with IsGap=true.
//
// TODO: internship-exercise — implement BackwardFill (NOCB: next observation
// carried backward) as a counterpart and register it in DefaultRegistry.
type ForwardFill struct{}

// Name returns the algorithm's identifier for use with the Registry.
func (f *ForwardFill) Name() string { return "forward_fill" }

// Repair fills gap points by carrying the last non-gap value forward.
// Returns an error if the series has no non-gap point before the first gap
// (nothing to carry forward).
func (f *ForwardFill) Repair(points []fetcher.DataPoint) ([]fetcher.DataPoint, error) {
	out := copyPoints(points)

	var lastKnown *float64
	for i := range out {
		if !out[i].IsGap {
			// Update the running "last known value".
			v := out[i].Value
			lastKnown = &v
			continue
		}
		// Gap point: fill with the last known value if one exists.
		if lastKnown == nil {
			// Leading gap — no previous value available. Leave as-is.
			continue
		}
		out[i].Value = *lastKnown
		out[i].IsGap = false
	}

	// If the entire series is gaps, return an error to inform the caller.
	if lastKnown == nil {
		return nil, fmt.Errorf("forward fill: series contains only gap points; nothing to carry forward")
	}

	return out, nil
}
