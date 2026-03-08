package repair

import (
	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// LinearInterpolation fills gaps by computing a straight line between the last
// known value before the gap and the first known value after it.
//
// Mathematical background:
//
//	Given two anchor points (t0, v0) and (t1, v1), the interpolated value at
//	time t is:
//
//	  v(t) = v0 + (v1 - v0) * (t - t0) / (t1 - t0)
//
// This is the simplest form of polynomial interpolation (degree 1). It works
// well for smoothly varying series (e.g. asset prices over short windows) but
// will introduce bias if the true underlying process is non-linear.
//
// Edge cases:
//   - Gaps at the very start of the series (no anchor before) are left as-is.
//   - Gaps at the very end of the series (no anchor after) are left as-is.
//
// TODO: internship-exercise — implement cubic spline interpolation for smoother
// curves when gaps span many intervals.
type LinearInterpolation struct{}

// Name returns the algorithm's identifier for use with the Registry.
func (l *LinearInterpolation) Name() string { return "linear" }

// Repair fills gap points by linear interpolation. Points at the edges of the
// series where only one anchor is available are left unchanged (IsGap remains
// true, value unchanged).
func (l *LinearInterpolation) Repair(points []fetcher.DataPoint) ([]fetcher.DataPoint, error) {
	out := copyPoints(points)

	i := 0
	for i < len(out) {
		if !out[i].IsGap {
			i++
			continue
		}

		// Found a gap at index i. Find the anchor before (left) and after (right).
		leftIdx := i - 1
		if leftIdx < 0 {
			// No anchor before this gap — skip the entire leading gap segment.
			for i < len(out) && out[i].IsGap {
				i++
			}
			continue
		}

		// Find the right anchor: the first non-gap point after the gap segment.
		rightIdx := i
		for rightIdx < len(out) && out[rightIdx].IsGap {
			rightIdx++
		}
		if rightIdx >= len(out) {
			// No anchor after this gap — leave the trailing gap segment as-is.
			break
		}

		// Both anchors are available. Interpolate each gap point in [i, rightIdx).
		leftTime := out[leftIdx].Timestamp
		leftVal := out[leftIdx].Value
		rightTime := out[rightIdx].Timestamp
		rightVal := out[rightIdx].Value

		// Total duration of the gap segment (from left anchor to right anchor).
		totalDuration := rightTime.Sub(leftTime).Seconds()

		for j := i; j < rightIdx; j++ {
			// Fraction of the way from the left anchor to the right anchor.
			fraction := out[j].Timestamp.Sub(leftTime).Seconds() / totalDuration
			out[j].Value = leftVal + (rightVal-leftVal)*fraction
			out[j].IsGap = false
		}

		i = rightIdx
	}

	return out, nil
}
