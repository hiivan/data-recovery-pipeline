// Package metrics implements Layer 4 of the data-recovery pipeline: computing
// financial risk metrics on the repaired time series.
//
// Two metrics are implemented:
//
//  1. Rolling Volatility — a windowed standard deviation of returns, annualised
//     using the 252-trading-day convention. This is the most widely used measure
//     of short-term price risk in equities and crypto markets.
//
//  2. Historical Value at Risk (VaR) — the loss that is not expected to be
//     exceeded with a given probability (e.g. 95%) over one period. Unlike
//     parametric VaR (which assumes normally distributed returns), historical
//     simulation uses the actual empirical return distribution.
//
// NOTE: Why put both metrics in one Engine struct rather than free functions?
//
// Using a struct lets us add configuration later (e.g. an annualisation factor
// for non-daily data) without changing the function signatures. It also groups
// logically related operations under a single type, which is easier to mock in
// tests for packages that depend on this one.
package metrics

import (
	"fmt"
	"math"
	"sort"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// Engine provides risk metric calculations on a slice of DataPoints.
type Engine struct{}

// RollingVolatility computes the annualised rolling standard deviation of
// log returns for the provided DataPoints.
//
// Financial background:
//
//	Volatility is the standard deviation of an asset's returns over a period.
//	In practice, "log returns" are used instead of simple returns because they
//	are time-additive and better-behaved statistically:
//
//	  log_return[i] = ln(price[i] / price[i-1])
//
//	The rolling standard deviation is computed over a sliding window of size
//	windowSize. Annualisation scales the per-period std-dev to a yearly figure
//	using the 252-trading-day convention (the approximate number of trading days
//	per year in US equity markets):
//
//	  annualised_vol = rolling_std_dev * sqrt(252)
//
// Parameters:
//   - points:     time-sorted slice of DataPoints (must have no IsGap=true entries
//     after the repair step; they are skipped here but produce no volatility value).
//   - windowSize: number of returns per rolling window. Must be >= 2.
//
// Returns a new slice where each DataPoint's Value is the annualised rolling
// volatility at that point's timestamp. The returned slice is shorter than the
// input by (windowSize) because the first window is consumed before the first
// value can be produced.
func (e *Engine) RollingVolatility(points []fetcher.DataPoint, windowSize int) []fetcher.DataPoint {
	if windowSize < 2 || len(points) < windowSize+1 {
		// Not enough data to compute even one window.
		return nil
	}

	// Step 1: compute log returns.
	// We need at least windowSize returns, so we need at least windowSize+1 prices.
	returns := make([]float64, 0, len(points)-1)
	returnTimestamps := make([]fetcher.DataPoint, 0, len(points)-1)
	for i := 1; i < len(points); i++ {
		prev := points[i-1]
		curr := points[i]
		if prev.IsGap || curr.IsGap || prev.Value <= 0 || curr.Value <= 0 {
			// Skip pairs that involve gap points or non-positive prices.
			// Non-positive prices would make ln() undefined.
			continue
		}
		logReturn := math.Log(curr.Value / prev.Value)
		returns = append(returns, logReturn)
		returnTimestamps = append(returnTimestamps, curr)
	}

	if len(returns) < windowSize {
		return nil
	}

	// Step 2: slide the window across the returns and compute std-dev for each.
	var result []fetcher.DataPoint
	for i := windowSize - 1; i < len(returns); i++ {
		window := returns[i-windowSize+1 : i+1]
		stdDev := populationStdDev(window)

		// Step 3: annualise by multiplying by sqrt(252).
		annualisedVol := stdDev * math.Sqrt(252)

		result = append(result, fetcher.DataPoint{
			Timestamp: returnTimestamps[i].Timestamp,
			Value:     annualisedVol,
			Tags:      returnTimestamps[i].Tags,
		})
	}

	return result
}

// HistoricalVaR computes the Value at Risk (VaR) using the historical simulation
// method at the given confidence level.
//
// Financial background:
//
//	VaR answers the question: "What is the maximum loss I should expect over one
//	period with X% confidence?"
//
//	Historical simulation uses the actual past return distribution rather than
//	assuming a specific distribution (like the normal distribution). The steps are:
//
//	 1. Compute log returns from the price series.
//	 2. Sort returns in ascending order (worst first).
//	 3. The VaR at confidence level c is the return at the (1-c) percentile.
//	    For example, at 95% confidence, VaR = the 5th-percentile return.
//	    This is expressed as a positive number representing the potential loss.
//
//	Example: if 95% VaR = 0.03, there is a 5% chance of losing more than 3%
//	in a single period.
//
// Parameters:
//   - points:          time-sorted slice of DataPoints with no gap entries.
//   - confidenceLevel: e.g. 0.95 for 95% VaR. Must be in (0, 1).
//
// Returns the VaR as a positive float64 (the magnitude of the potential loss).
// Returns an error if there are fewer than 2 non-gap points.
func (e *Engine) HistoricalVaR(points []fetcher.DataPoint, confidenceLevel float64) (float64, error) {
	if confidenceLevel <= 0 || confidenceLevel >= 1 {
		return 0, fmt.Errorf("metrics: confidenceLevel must be in (0,1), got %.4f", confidenceLevel)
	}

	// Compute log returns, skipping gap points and non-positive prices.
	var returns []float64
	for i := 1; i < len(points); i++ {
		prev, curr := points[i-1], points[i]
		if prev.IsGap || curr.IsGap || prev.Value <= 0 || curr.Value <= 0 {
			continue
		}
		returns = append(returns, math.Log(curr.Value/prev.Value))
	}

	if len(returns) < 2 {
		return 0, fmt.Errorf("metrics: need at least 2 non-gap points to compute VaR, got %d returns", len(returns))
	}

	// Sort returns in ascending order (most negative = worst loss first).
	sorted := make([]float64, len(returns))
	copy(sorted, returns)
	sort.Float64s(sorted)

	// The VaR percentile index: floor((1 - confidenceLevel) * N).
	// At 95% confidence with 100 returns: index = floor(0.05 * 100) = 5,
	// meaning the 5th-worst return is the VaR threshold.
	idx := int(math.Floor((1-confidenceLevel) * float64(len(sorted))))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}

	// VaR is expressed as a positive number (a loss magnitude).
	// sorted[idx] is likely negative (a loss), so we negate it.
	varValue := -sorted[idx]
	if varValue < 0 {
		// If the worst return is positive (all returns were gains), VaR = 0.
		varValue = 0
	}

	return varValue, nil
}

// populationStdDev computes the population standard deviation of a float64 slice.
// Returns 0 if the slice is empty or has one element.
func populationStdDev(values []float64) float64 {
	if len(values) < 2 {
		return 0
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))

	var sumSq float64
	for _, v := range values {
		d := v - mean
		sumSq += d * d
	}
	return math.Sqrt(sumSq / float64(len(values)))
}
