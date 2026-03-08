package metrics

import (
	"math"
	"testing"
	"time"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

func makePriceSeries(prices ...float64) []fetcher.DataPoint {
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	pts := make([]fetcher.DataPoint, len(prices))
	for i, p := range prices {
		pts[i] = fetcher.DataPoint{
			Timestamp: base.Add(time.Duration(i) * 24 * time.Hour),
			Value:     p,
		}
	}
	return pts
}

func TestRollingVolatility_OutputLength(t *testing.T) {
	// 10 prices → 9 returns → windowSize=3 → expect 7 volatility points.
	prices := makePriceSeries(100, 101, 102, 103, 104, 105, 106, 107, 108, 109)
	e := &Engine{}
	got := e.RollingVolatility(prices, 3)

	wantLen := 7 // len(returns) - windowSize + 1 = 9 - 3 + 1
	if len(got) != wantLen {
		t.Errorf("RollingVolatility len=%d, want %d", len(got), wantLen)
	}
}

func TestRollingVolatility_InsufficientData(t *testing.T) {
	e := &Engine{}
	// Fewer points than windowSize+1 → nil returned.
	if got := e.RollingVolatility(makePriceSeries(100, 101), 5); got != nil {
		t.Errorf("expected nil for insufficient data, got %d points", len(got))
	}
}

func TestRollingVolatility_ConstantPrices(t *testing.T) {
	// Constant prices → zero log returns → zero volatility.
	prices := makePriceSeries(100, 100, 100, 100, 100, 100)
	e := &Engine{}
	got := e.RollingVolatility(prices, 3)
	for i, p := range got {
		if math.Abs(p.Value) > 1e-12 {
			t.Errorf("[%d] volatility=%.6f, want 0 for constant series", i, p.Value)
		}
	}
}

func TestHistoricalVaR_Basic(t *testing.T) {
	// A series with some gains and some losses.
	prices := makePriceSeries(100, 101, 99, 98, 102, 100, 97, 103, 105, 100)
	e := &Engine{}
	varVal, err := e.HistoricalVaR(prices, 0.95)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// VaR must be >= 0 (it is a loss magnitude, not a signed return).
	if varVal < 0 {
		t.Errorf("VaR=%.6f, must be >= 0", varVal)
	}
}

func TestHistoricalVaR_InvalidConfidence(t *testing.T) {
	e := &Engine{}
	prices := makePriceSeries(100, 101, 102)

	if _, err := e.HistoricalVaR(prices, 0); err == nil {
		t.Error("confidence=0: expected error, got nil")
	}
	if _, err := e.HistoricalVaR(prices, 1.0); err == nil {
		t.Error("confidence=1.0: expected error, got nil")
	}
}

func TestHistoricalVaR_TooFewPoints(t *testing.T) {
	e := &Engine{}
	// Only one point → zero returns → error.
	if _, err := e.HistoricalVaR(makePriceSeries(100), 0.95); err == nil {
		t.Error("expected error for single point, got nil")
	}
}
