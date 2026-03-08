// Package repair implements Layer 3 of the data-recovery pipeline: the pluggable
// repair algorithm framework.
//
// The central design here is the Algorithm interface + Registry pattern. Instead
// of a switch statement that hard-codes all algorithms (which would require
// modifying core code every time a new algorithm is added), we define an interface
// and a registry that maps algorithm names to implementations.
//
// This follows the Open/Closed Principle: the system is open for extension
// (add a new struct that implements Algorithm and register it) but closed for
// modification (no existing code changes). A new intern can add "exponential
// smoothing" repair without touching linear.go or mean.go at all.
package repair

import (
	"fmt"

	"github.com/ivanang/data-recovery-pipeline/internal/fetcher"
)

// Algorithm is the interface that every repair strategy must implement.
//
// NOTE: Why an interface instead of a function type?
//
// A function type (e.g. `type AlgorithmFunc func([]DataPoint) []DataPoint`)
// would work for simple cases, but an interface also lets each algorithm carry
// its own name and, in the future, per-algorithm configuration (e.g. a window
// size for exponential smoothing). The Name() method specifically enables the
// Registry to self-describe its contents — useful for the ListAlgorithms gRPC
// endpoint.
type Algorithm interface {
	// Name returns the unique string identifier for this algorithm.
	// Callers use this name when selecting an algorithm via the Registry.
	// Examples: "linear", "mean", "forward_fill".
	Name() string

	// Repair processes the input slice and returns a new slice where every
	// DataPoint with IsGap=true has been assigned a repaired value, and
	// IsGap has been reset to false.
	//
	// The input slice must not be modified in place. Algorithms should
	// return a new slice (or a copy) to avoid surprising the caller.
	//
	// Returns an error only for unrecoverable situations (e.g., a series
	// with no non-gap points, making repair impossible).
	Repair(points []fetcher.DataPoint) ([]fetcher.DataPoint, error)
}

// Registry stores a named set of Algorithm implementations and allows callers
// to look one up by name at runtime.
//
// NOTE: Why a Registry instead of a package-level map?
//
// A Registry is a struct with methods, so it can be instantiated, passed around,
// and replaced in tests. A package-level map is global state — it makes tests
// that modify the registry interfere with each other. Struct + methods = explicit
// ownership and easier testing.
//
// TODO: internship-exercise — add thread safety to the Registry using a
// sync.RWMutex so that algorithms can be registered concurrently (e.g. loaded
// as plugins at startup while requests are already arriving).
type Registry struct {
	algorithms map[string]Algorithm
}

// NewRegistry creates an empty Registry.
func NewRegistry() *Registry {
	return &Registry{algorithms: make(map[string]Algorithm)}
}

// Register adds an Algorithm to the registry under its Name(). If an algorithm
// with the same name already exists, it is silently replaced — this allows tests
// to override default algorithms without error.
func (r *Registry) Register(a Algorithm) {
	r.algorithms[a.Name()] = a
}

// Get retrieves the Algorithm registered under name. If no algorithm with that
// name has been registered, Get returns a descriptive error so that the caller
// can surface a helpful message to the user rather than a nil-pointer panic.
func (r *Registry) Get(name string) (Algorithm, error) {
	a, ok := r.algorithms[name]
	if !ok {
		return nil, fmt.Errorf("repair: unknown algorithm %q (registered: %v)", name, r.Names())
	}
	return a, nil
}

// Names returns the names of all registered algorithms in no guaranteed order.
// Used by the ListAlgorithms gRPC endpoint.
func (r *Registry) Names() []string {
	names := make([]string, 0, len(r.algorithms))
	for name := range r.algorithms {
		names = append(names, name)
	}
	return names
}

// DefaultRegistry returns a Registry pre-loaded with all built-in algorithms.
// This is the Registry wired into the server at startup.
func DefaultRegistry() *Registry {
	r := NewRegistry()
	r.Register(&LinearInterpolation{})
	r.Register(&MeanSubstitution{})
	r.Register(&ForwardFill{})
	return r
}

// copyPoints returns a deep copy of points so that algorithms can safely mutate
// the returned slice without affecting the caller's original data.
func copyPoints(points []fetcher.DataPoint) []fetcher.DataPoint {
	out := make([]fetcher.DataPoint, len(points))
	for i, p := range points {
		// Tags map must be copied independently; a slice copy only copies the
		// map header (pointer), not the underlying data.
		out[i] = fetcher.DataPoint{
			Timestamp: p.Timestamp,
			Value:     p.Value,
			IsGap:     p.IsGap,
			Tags:      copyTags(p.Tags),
		}
	}
	return out
}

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
