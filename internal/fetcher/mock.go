package fetcher

import (
	"context"
	"time"
)

// MockFetcher is a test double for the Fetcher interface. It returns a
// deterministic, configurable slice of DataPoints without requiring a live
// InfluxDB instance.
//
// NOTE: Why export MockFetcher from the fetcher package (rather than only
// defining it in test files)?
//
// Placing it here lets other packages (pipeline, api/grpc) also use it in
// their tests without having to redefine it. The alternative — one mock per
// package — leads to duplicated boilerplate. Exporting from the source
// package is a common Go pattern when the mock is genuinely reusable.
type MockFetcher struct {
	// Points is the fixed slice returned by every call to Fetch.
	// Tests set this field directly before calling the code under test.
	Points []DataPoint
	// Err, if non-nil, is returned by Fetch instead of Points.
	// Use this to simulate a database outage.
	Err error
}

// Fetch implements the Fetcher interface. It ignores all parameters and returns
// the pre-configured Points (or Err). This makes tests fully deterministic:
// callers control the exact data the fetcher produces.
func (m *MockFetcher) Fetch(_ context.Context, _, _ string, _, _ time.Time) ([]DataPoint, error) {
	if m.Err != nil {
		return nil, m.Err
	}
	// Return a copy so that tests that mutate the slice do not affect the
	// original fixture stored on the mock.
	result := make([]DataPoint, len(m.Points))
	copy(result, m.Points)
	return result, nil
}

// GenerateSyntheticPoints creates a slice of evenly-spaced DataPoints starting
// at start, with each point separated by interval. Values follow a simple sine
// wave scaled to the range [base-amplitude, base+amplitude].
//
// This helper is useful for building realistic-looking test data without
// hard-coding large slices of structs.
//
// TODO: internship-exercise — extend this generator to introduce random noise
// or occasional outliers, then verify that DetectAnomalies catches them.
func GenerateSyntheticPoints(start time.Time, interval time.Duration, count int, base, amplitude float64) []DataPoint {
	points := make([]DataPoint, count)
	for i := 0; i < count; i++ {
		// Use a simple deterministic value pattern (linear ramp + small offset)
		// so that tests can assert exact expected values without floating-point
		// surprises from trigonometric functions.
		value := base + amplitude*float64(i%10)/10.0
		points[i] = DataPoint{
			Timestamp: start.Add(time.Duration(i) * interval),
			Value:     value,
			Tags:      map[string]string{"asset": "BTC", "metric": "price"},
		}
	}
	return points
}
