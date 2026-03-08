// Package pipeline implements the orchestrator (Layer 5) that ties all other
// layers together into a single Run call.
//
// The Pipeline struct holds references to a Fetcher, an Algorithm, and an
// Engine. Callers construct it with the dependencies they want (real or mock)
// and call Run with configuration. This is the "composition root" pattern: all
// wiring happens here, and each component is unaware of the others.
//
// NOTE: Why an explicit Pipeline struct instead of a top-level Run function?
//
// A top-level function would need to accept every dependency as a parameter,
// which becomes unwieldy as the system grows. A struct lets you construct the
// dependencies once (at server startup) and reuse the same Pipeline for many
// concurrent requests, which is efficient and keeps request handlers simple.
package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/ivanang/data-recovery-pipeline/internal/detector"
	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
	"github.com/ivanang/data-recovery-pipeline/internal/metrics"
	"github.com/ivanang/data-recovery-pipeline/internal/repair"
)

// Pipeline orchestrates the full data-recovery workflow:
//
//  1. Fetch raw data from the data source.
//  2. Detect structural gaps (missing intervals).
//  3. Detect statistical anomalies (outliers).
//  4. Repair gap and anomaly points using the configured algorithm.
//  5. Recalculate risk metrics on the clean series.
type Pipeline struct {
	// Fetcher retrieves raw DataPoints from the upstream data source.
	// Injected at construction time; can be InfluxFetcher or MockFetcher.
	Fetcher fetcher.Fetcher

	// Algorithm repairs gap and anomaly points.
	// Selected by the caller via the repair.Registry.
	Algorithm repair.Algorithm

	// Engine computes risk metrics on the repaired series.
	Engine metrics.Engine
}

// RunConfig contains all parameters for a single pipeline execution.
type RunConfig struct {
	// Bucket is the InfluxDB bucket (or logical data store) to query.
	Bucket string
	// Measurement is the InfluxDB measurement name (table/metric name).
	Measurement string
	// Start and End define the time range of data to process.
	Start, End time.Time
	// ExpectedInterval is the nominal cadence between data points.
	// Used by DetectGaps to identify missing intervals.
	ExpectedInterval time.Duration
	// ZScoreThreshold controls anomaly sensitivity for DetectAnomalies.
	// A lower value flags more points as anomalous.
	ZScoreThreshold float64
}

// Result holds the output of a completed pipeline run.
type Result struct {
	// Original is the raw data returned by the Fetcher, before any processing.
	Original []fetcher.DataPoint
	// Patched is the series after gaps have been detected and repaired.
	Patched []fetcher.DataPoint
	// Volatility is the rolling annualised volatility series, computed on Patched.
	Volatility []fetcher.DataPoint
	// VaR is the 95% historical Value at Risk, computed on Patched.
	VaR float64
}

// Run executes the full pipeline for the given configuration and returns the
// result. Each step passes its output to the next, forming a data processing
// pipeline akin to Unix pipes.
//
// The fixed execution order is:
//  1. Fetch
//  2. DetectGaps (structural placeholder insertion)
//  3. DetectAnomalies (statistical outlier flagging)
//  4. Repair
//  5. RollingVolatility + HistoricalVaR
//
// NOTE: Why run DetectGaps before DetectAnomalies?
//
// DetectAnomalies computes a rolling mean and std-dev over a window. If the
// window contains a structural gap placeholder (Value=0.0), it would skew
// the statistics and potentially flag normal values as anomalies. By running
// DetectGaps first, we ensure the series is uniformly spaced before any
// statistical analysis.
func (p *Pipeline) Run(ctx context.Context, cfg RunConfig) (*Result, error) {
	// Step 1: Fetch raw data.
	raw, err := p.Fetcher.Fetch(ctx, cfg.Bucket, cfg.Measurement, cfg.Start, cfg.End)
	if err != nil {
		return nil, fmt.Errorf("pipeline: fetch failed: %w", err)
	}

	// Step 2: Detect structural gaps (missing intervals).
	withGaps := detector.DetectGaps(raw, cfg.ExpectedInterval)

	// Step 3: Detect statistical anomalies.
	// Only run anomaly detection if a positive threshold is provided.
	// A threshold of 0 would flag every point, which is never useful.
	withAnomalies := withGaps
	if cfg.ZScoreThreshold > 0 {
		withAnomalies = detector.DetectAnomalies(withGaps, cfg.ZScoreThreshold)
	}

	// Step 4: Repair gap and anomaly points.
	patched, err := p.Algorithm.Repair(withAnomalies)
	if err != nil {
		return nil, fmt.Errorf("pipeline: repair failed: %w", err)
	}

	// Step 5a: Compute rolling volatility on the repaired series.
	// Window size of 20 is a common default for short-term volatility.
	const volatilityWindow = 20
	volatility := p.Engine.RollingVolatility(patched, volatilityWindow)

	// Step 5b: Compute 95% historical VaR.
	varValue, err := p.Engine.HistoricalVaR(patched, 0.95)
	if err != nil {
		// VaR failure is non-fatal (e.g. too few points after repair) — we
		// return VaR=0 and continue rather than aborting the whole pipeline.
		varValue = 0
	}

	return &Result{
		Original:   raw,
		Patched:    patched,
		Volatility: volatility,
		VaR:        varValue,
	}, nil
}
