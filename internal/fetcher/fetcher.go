// Package fetcher implements Layer 1 of the data-recovery pipeline: fetching
// raw time-series data from InfluxDB and presenting it as a uniform slice of
// DataPoint values.
//
// In the overall pipeline architecture this package sits at the very bottom of
// the stack.  All other layers (detector, repair, metrics, pipeline) depend on
// the DataPoint type defined here, but fetcher itself has no dependencies on
// those layers.  This keeps the dependency graph acyclic and the package easy
// to test in isolation.
//
// The key design choice is the Fetcher interface: callers program against the
// interface rather than a concrete struct.  That means unit tests can swap in a
// MockFetcher (no live database needed) and future engineers can swap in a
// different time-series backend without touching the rest of the codebase.
package fetcher

import (
	"context"
	"time"
)

// DataPoint is the central data transfer object used throughout the entire
// pipeline.  Every layer reads and writes DataPoint values, so keeping the
// struct here (in the fetcher package) gives a single, authoritative
// definition.
//
// Field descriptions:
//
//   - Timestamp: the instant at which the measurement was recorded.  All
//     DataPoints in a series should be sorted by Timestamp in ascending order
//     before being passed to the detector or repair layers.
//
//   - Value: the numeric measurement (e.g. an asset price, a sensor reading).
//     When IsGap is true the Value field still carries the original reading if
//     the gap was flagged by DetectAnomalies; for structural placeholder points
//     inserted by DetectGaps, Value defaults to 0.0.
//
//   - Tags: arbitrary key/value metadata attached to the measurement.
//     Example: {"asset": "BTC", "metric": "price"}.  Tags are copied verbatim
//     from InfluxDB and are not interpreted by the pipeline.
//
//   - IsGap: set to true by the detector layer when a point is missing or
//     anomalous.  Repair algorithms look for IsGap==true and replace those
//     values.  Once repaired, IsGap is set back to false.
type DataPoint struct {
	Timestamp time.Time
	Value     float64
	Tags      map[string]string // e.g., {"asset": "BTC", "metric": "price"}
	IsGap     bool              // set true by detector when value is missing
}

// Fetcher is the interface that any data-source implementation must satisfy.
// The single Fetch method retrieves a time-bounded slice of DataPoints from a
// named bucket and measurement.
//
// NOTE: Why an interface instead of a concrete struct?
//
//  1. Testability — MockFetcher (defined in this package) satisfies Fetcher
//     without requiring a live InfluxDB instance.  Every unit test in the
//     pipeline can therefore run in a plain `go test` environment with no
//     external infrastructure.
//
//  2. Swappability — if the team decides to migrate from InfluxDB to
//     TimescaleDB or any other time-series store in the future, only a new
//     implementation of this interface needs to be written.  The detector,
//     repair, metrics, and pipeline packages remain completely unchanged.
//
// This is the "dependency inversion principle" in practice: high-level modules
// (the pipeline orchestrator) depend on an abstraction (Fetcher), not on a
// low-level detail (InfluxDB client calls).
type Fetcher interface {
	// Fetch retrieves all DataPoints recorded for the given bucket and
	// measurement whose Timestamps fall within [start, end].  The returned
	// slice is expected to be sorted by Timestamp in ascending order.
	//
	// ctx is used for cancellation; callers should pass a context with a
	// deadline so that a slow or unreachable database does not block
	// indefinitely.
	//
	// An error is returned if the underlying data source is unreachable or
	// returns an unexpected response.
	Fetch(ctx context.Context, bucket, measurement string, start, end time.Time) ([]DataPoint, error)
}
