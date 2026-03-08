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
	"fmt"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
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

// InfluxFetcher is a concrete implementation of the Fetcher interface that
// reads time-series data from an InfluxDB v2 instance using the official Go
// client library (github.com/influxdata/influxdb-client-go/v2).
//
// Connection parameters (URL, Token, Org) are supplied at construction time
// and held on the struct.  A single client is reused across calls, which is
// safe because the InfluxDB client is designed for concurrent use.
type InfluxFetcher struct {
	client influxdb2.Client
	queryAPI api.QueryAPI

	// URL is the base address of the InfluxDB instance, e.g. "http://localhost:8086".
	URL string
	// Token is the InfluxDB authentication token.
	Token string
	// Org is the InfluxDB organisation name associated with the token.
	Org string
}

// NewInfluxFetcher creates a new InfluxFetcher that connects to the InfluxDB
// instance at url, authenticates with token, and queries the given org.
//
// The underlying HTTP client is created lazily by the InfluxDB library; no
// network connection is made until the first query.
func NewInfluxFetcher(url, token, org string) *InfluxFetcher {
	client := influxdb2.NewClient(url, token)
	return &InfluxFetcher{
		client:   client,
		queryAPI: client.QueryAPI(org),
		URL:      url,
		Token:    token,
		Org:      org,
	}
}

// Fetch retrieves all DataPoints for the given bucket and measurement whose
// Timestamps fall within [start, end].
//
// Internally it builds a Flux query — InfluxDB's functional query language —
// and parses the tabular result set into a []DataPoint slice.
//
// The returned slice is sorted by Timestamp ascending (InfluxDB guarantees
// this when no explicit sort override is applied).
func (f *InfluxFetcher) Fetch(ctx context.Context, bucket, measurement string, start, end time.Time) ([]DataPoint, error) {
	// Step 1: Build the Flux query string.
	//
	// Flux queries are built as a pipeline of transformations (using the |>
	// operator, similar to Unix pipes).  We start with `from(bucket: ...)`,
	// then narrow the time window with `range`, then filter to a single
	// measurement with `filter`.
	//
	// time.RFC3339Nano is used so that nanosecond precision is preserved.
	// InfluxDB stores timestamps with nanosecond resolution.
	flux := fmt.Sprintf(`
from(bucket: %q)
  |> range(start: %s, stop: %s)
  |> filter(fn: (r) => r._measurement == %q)
`,
		bucket,
		// Step 2: Format the time window boundaries as RFC3339 strings.
		// InfluxDB's Flux language accepts ISO 8601 / RFC 3339 datetime literals.
		start.UTC().Format(time.RFC3339Nano),
		end.UTC().Format(time.RFC3339Nano),
		measurement,
	)

	// Step 3: Execute the Flux query via the QueryAPI.
	// The QueryAPI.QueryWithParams method returns a *QueryTableResult that
	// we iterate row-by-row.
	result, err := f.queryAPI.Query(ctx, flux)
	if err != nil {
		return nil, fmt.Errorf("influxfetcher: query failed: %w", err)
	}
	defer result.Close()

	// Step 4: Iterate over the query results and convert each row into a
	// DataPoint.  InfluxDB returns data in an "annotated CSV" format; the Go
	// client parses this automatically and exposes typed field accessors.
	var points []DataPoint
	for result.Next() {
		record := result.Record()

		// Each record has a "_time" column (the timestamp), a "_value" column
		// (the numeric measurement), and zero or more tag columns.
		ts := record.Time()
		val, ok := record.Value().(float64)
		if !ok {
			// Some measurements store values as int64 or other types.
			// We do a best-effort conversion here so that the pipeline
			// continues rather than stopping on a type mismatch.
			switch v := record.Value().(type) {
			case int64:
				val = float64(v)
			case float32:
				val = float64(v)
			default:
				// Unknown type — skip this record and continue.
				continue
			}
		}

		// Step 5: Copy tag values from the record into the Tags map.
		// Tags are metadata (e.g. asset name, region) stored alongside the
		// measurement in InfluxDB.
		tags := make(map[string]string)
		for k, v := range record.Values() {
			// Skip system columns (prefixed with "_") — they are InfluxDB
			// internals like _measurement, _field, _time, _value.
			if len(k) > 0 && k[0] == '_' {
				continue
			}
			if sv, ok := v.(string); ok {
				tags[k] = sv
			}
		}

		points = append(points, DataPoint{
			Timestamp: ts,
			Value:     val,
			Tags:      tags,
		})
	}

	// Step 6: Check whether the iteration ended due to an error.
	// result.Err() is non-nil only if an error occurred mid-stream.
	if err := result.Err(); err != nil {
		return nil, fmt.Errorf("influxfetcher: reading results: %w", err)
	}

	return points, nil
}

// FetchStream is like Fetch but returns the results as a pair of channels
// instead of a slice, allowing the caller to start processing rows as they
// arrive rather than waiting for the entire query to complete.
//
// The caller should read from dataCh and errCh concurrently (e.g. using a
// select loop).  Both channels are closed when the stream ends, either
// normally or due to an error.
//
// NOTE: Why a separate error channel instead of closing dataCh silently on error?
//
// Closing the data channel without signalling what went wrong would make it
// impossible for the caller to distinguish "the stream ended normally" from
// "the stream ended because a network error occurred halfway through".  Hiding
// errors like that would cause the pipeline to silently process incomplete
// data, which is worse than returning an error.  A dedicated error channel
// makes errors explicit, easy to test (just check whether errCh received a
// value), and composable with Go's select statement.
//
// TODO: internship-exercise — implement write-back to InfluxDB after repair:
// add a WritePoints(ctx context.Context, bucket string, points []DataPoint) error
// method on InfluxFetcher that uses the InfluxDB WriteAPI to persist repaired
// DataPoints back to the database.
func (f *InfluxFetcher) FetchStream(ctx context.Context, bucket, measurement string, start, end time.Time) (<-chan DataPoint, <-chan error) {
	dataCh := make(chan DataPoint)
	errCh := make(chan error, 1) // buffered so the goroutine never blocks when sending an error

	go func() {
		// Always close both channels when the goroutine exits.
		// This signals to the caller that no more data (or errors) will arrive.
		defer close(dataCh)
		defer close(errCh)

		// Build the same Flux query used in Fetch.
		flux := fmt.Sprintf(`
from(bucket: %q)
  |> range(start: %s, stop: %s)
  |> filter(fn: (r) => r._measurement == %q)
`,
			bucket,
			start.UTC().Format(time.RFC3339Nano),
			end.UTC().Format(time.RFC3339Nano),
			measurement,
		)

		result, err := f.queryAPI.Query(ctx, flux)
		if err != nil {
			errCh <- fmt.Errorf("influxfetcher stream: query failed: %w", err)
			return
		}
		defer result.Close()

		// Stream each row to the caller as it arrives.
		for result.Next() {
			// Check context cancellation between rows so the goroutine can
			// stop promptly if the caller no longer needs the data.
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			default:
			}

			record := result.Record()
			ts := record.Time()
			val, ok := record.Value().(float64)
			if !ok {
				switch v := record.Value().(type) {
				case int64:
					val = float64(v)
				case float32:
					val = float64(v)
				default:
					continue
				}
			}

			tags := make(map[string]string)
			for k, v := range record.Values() {
				if len(k) > 0 && k[0] == '_' {
					continue
				}
				if sv, ok := v.(string); ok {
					tags[k] = sv
				}
			}

			// Send the DataPoint to the caller.  If the caller's context is
			// cancelled while we are blocked here, we stop gracefully.
			select {
			case dataCh <- DataPoint{Timestamp: ts, Value: val, Tags: tags}:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}

		if err := result.Err(); err != nil {
			errCh <- fmt.Errorf("influxfetcher stream: reading results: %w", err)
		}
	}()

	return dataCh, errCh
}
