// Package detector implements Layer 2 of the data-recovery pipeline: scanning a
// time series for missing intervals (gaps) and statistical anomalies.
//
// In the overall architecture, detector sits between the fetcher and the repair
// layers. The fetcher delivers raw DataPoints; detector enriches them by marking
// problem points with IsGap=true and inserting placeholder DataPoints wherever
// intervals are missing. The repair layer then uses those markers to patch values.
//
// Design decision: detector functions are pure functions (no state, no methods on
// a struct). Pure functions are easier to test — you pass in data, you get data
// back, no side effects to worry about.
package detector

import (
	"math"
	"time"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// DetectGaps scans a time-sorted slice of DataPoints and inserts placeholder
// points wherever the gap between consecutive timestamps exceeds expectedInterval.
//
// When a gap spans multiple intervals, one placeholder is inserted per missing
// interval. For example: if expectedInterval is 1 minute and two consecutive
// points are 4 minutes apart, three placeholder points are inserted between them
// (one at +1 min, one at +2 min, one at +3 min). This keeps the series at a
// uniform cadence and makes every missing slot visible to the repair layer.
//
// Placeholder points have:
//   - Timestamp: the expected timestamp of the missing slot
//   - Value:     0.0 (no measured value; the repair layer will fill this in)
//   - IsGap:     true
//   - Tags:      copied from the previous point so that metadata is preserved
//
// NOTE: Why insert one placeholder per missing interval rather than one per gap?
//
// Linear interpolation (one of the repair algorithms) needs to know the exact
// timestamps it is filling. If a 10-minute gap collapses to a single placeholder,
// the algorithm can only produce one interpolated value, not nine. Expanding the
// gap into individual-interval slots gives repair algorithms the full resolution
// they need to reconstruct the series faithfully.
func DetectGaps(points []fetcher.DataPoint, expectedInterval time.Duration) []fetcher.DataPoint {
	if len(points) < 2 {
		// With fewer than two points there are no consecutive pairs to compare,
		// so there is nothing to detect.
		return points
	}

	// result will hold the original points interleaved with any placeholder points.
	// Pre-allocate with the original length as a lower bound; it will grow as
	// placeholders are appended.
	result := make([]fetcher.DataPoint, 0, len(points))
	result = append(result, points[0])

	for i := 1; i < len(points); i++ {
		prev := points[i-1]
		curr := points[i]

		gap := curr.Timestamp.Sub(prev.Timestamp)

		// Insert a placeholder for each missing interval slot.
		// Integer division floors the count, which is correct: if the gap is
		// 1.5 × expectedInterval we insert 0 placeholders (only one interval
		// is truly missing; the extra 0.5 might be clock jitter).
		missingSlots := int(gap/expectedInterval) - 1
		for slot := 1; slot <= missingSlots; slot++ {
			placeholderTime := prev.Timestamp.Add(time.Duration(slot) * expectedInterval)
			result = append(result, fetcher.DataPoint{
				Timestamp: placeholderTime,
				Value:     0.0,
				Tags:      copyTags(prev.Tags),
				IsGap:     true,
			})
		}

		result = append(result, curr)
	}

	return result
}

// DetectAnomalies marks DataPoints as gaps (IsGap=true) when their value
// deviates by more than zScoreThreshold standard deviations from the rolling
// mean of the surrounding window.
//
// A z-score measures how many standard deviations a value is from the mean:
//
//	z = (value - mean) / stdDev
//
// If |z| > zScoreThreshold, the point is flagged as anomalous. Common thresholds
// are 2.0 (flags ~5% of data in a normal distribution) or 3.0 (flags ~0.3%).
//
// Window behaviour:
//   - The nominal window size is 20 points.
//   - For the first 19 points where fewer than 20 values are available, a
//     shrinking window is used: the mean and std-dev are computed over however
//     many points have been seen so far. No points are silently skipped.
//
// When a point is flagged, its original Value is preserved (IsGap is set to
// true but Value is not zeroed). This allows repair algorithms to optionally
// reference the original reading.
//
// NOTE: Why preserve the original value on anomalous points?
//
// Some repair strategies might want to blend the original value with an
// interpolated one (e.g., partial correction) or log the original for auditing.
// Zeroing the value on detection would destroy that information permanently.
func DetectAnomalies(points []fetcher.DataPoint, zScoreThreshold float64) []fetcher.DataPoint {
	const windowSize = 20

	result := make([]fetcher.DataPoint, len(points))
	copy(result, points)

	for i := range result {
		// Determine the window: [windowStart, i] inclusive.
		windowStart := i - windowSize + 1
		if windowStart < 0 {
			windowStart = 0
		}
		window := result[windowStart : i+1]

		// Compute the mean and standard deviation of the window's values,
		// excluding points that are already marked as gaps (placeholders from
		// DetectGaps should not skew the statistics).
		mean, stdDev := windowStats(window)

		// If stdDev is zero (all values in the window are identical), no
		// meaningful z-score can be computed — skip anomaly detection for
		// this point. This avoids a division-by-zero.
		if stdDev == 0 {
			continue
		}

		z := math.Abs(result[i].Value-mean) / stdDev
		if z > zScoreThreshold {
			result[i].IsGap = true
			// Value is intentionally preserved — see the NOTE in the doc comment.
		}
	}

	return result
}

// windowStats returns the mean and population standard deviation of the Value
// fields in the provided window, ignoring any points already marked as gaps.
// If all points are gaps (no usable values), both return values are 0.
func windowStats(window []fetcher.DataPoint) (mean, stdDev float64) {
	var sum float64
	var count int
	for _, p := range window {
		if !p.IsGap {
			sum += p.Value
			count++
		}
	}
	if count == 0 {
		return 0, 0
	}
	mean = sum / float64(count)

	// Compute population standard deviation (divide by N, not N-1).
	// We use population std-dev rather than sample std-dev because we are
	// treating the window as the complete population of interest, not a
	// sample from a larger distribution.
	var sumSqDiff float64
	for _, p := range window {
		if !p.IsGap {
			diff := p.Value - mean
			sumSqDiff += diff * diff
		}
	}
	stdDev = math.Sqrt(sumSqDiff / float64(count))
	return mean, stdDev
}

// copyTags returns a shallow copy of the provided tags map. This is used when
// creating placeholder DataPoints so that later mutations to one point's Tags
// map do not accidentally affect another point.
func copyTags(tags map[string]string) map[string]string {
	if tags == nil {
		return nil
	}
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out
}
