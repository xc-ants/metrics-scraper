package contract

import (
	"context"
	"errors"
	"math"
	"time"
)

type Resource struct {
	Cluster   string `json:"cluster,omitempty"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	UID       string `json:"uid,omitempty"`
	Container string `json:"container,omitempty"`
	Instance  string `json:"instance,omitempty"`
}

// Labels is the canonical, sorted JSON encoding of the allowed dimensions.
// The empty string denotes no dimensions. Source is deliberately not part of Key.
type Key struct {
	Resource       Resource
	Metric, Labels string
}
type Quality string

const (
	OK          Quality = "ok"
	Partial     Quality = "partial"
	Stale       Quality = "stale"
	Missing     Quality = "missing"
	Unsupported Quality = "unsupported"
	Failed      Quality = "error"
)

type Sample struct {
	Key                              Key
	ObservedMS, ReceivedMS, WindowMS int64
	EstimatedTime                    bool
	Source                           string
	Value                            *float64
	Quality                          Quality
	Reason                           string
	Valid, Expected                  *int
	Owners                           []Resource
}

type Definition struct {
	Name, Kind, Unit, Field, Formula string
	Resources, Sources, Labels       []string
}

func contains(values []string, v string) bool {
	for _, s := range values {
		if s == v {
			return true
		}
	}
	return false
}

// Catalog returns a fresh snapshot so a caller cannot mutate the registry.
func Catalog() []Definition {
	base := []Definition{
		{"cpu.usage_cores", "Gauge", "core", "usage.cpu", "quantity in cores", []string{"Node", "Pod", "Container"}, []string{"metrics-server", "kubelet"}, nil},
		{"memory.working_set_bytes", "Gauge", "byte", "usage.memory", "working set in bytes", []string{"Node", "Pod", "Container"}, []string{"metrics-server", "kubelet"}, nil},
		{"cpu.capacity_ratio", "Gauge", "ratio", "status.capacity.cpu", "usage / capacity", []string{"Node"}, []string{"derived"}, nil},
		{"network.receive_bytes_total", "Counter", "byte", "rxBytes", "cumulative", []string{"Pod", "Node"}, []string{"kubelet"}, []string{"interface"}},
		{"network.receive_bytes_per_second", "Gauge", "byte/s", "rxBytes", "delta / elapsed seconds", []string{"Pod", "Node"}, []string{"derived"}, []string{"interface"}},
		{"apiserver.request_duration_seconds_bucket", "Histogram", "count", "apiserver_request_duration_seconds_bucket", "cumulative bucket", []string{"APIServer"}, []string{"apiserver"}, []string{"le", "verb"}},
		{"apiserver.latency_p95_seconds", "Gauge", "s", "apiserver_request_duration_seconds_bucket", "quantile(0.95, sum by le(rate(bucket)))", []string{"APIServer"}, []string{"derived"}, nil},
	}
	return extend(base)
}

var definitions = Catalog()

func lookup(name, kind string) (Definition, bool) {
	for _, d := range definitions {
		if d.Name == name && contains(d.Resources, kind) {
			return d, true
		}
	}
	return Definition{}, false
}

var (
	ErrNoSample        = errors.New("no sample")
	ErrInvalid         = errors.New("invalid argument")
	ErrUnauthenticated = errors.New("unauthenticated")
	ErrForbidden       = errors.New("forbidden")
	ErrBody            = errors.New("body too large")
	ErrBudget          = errors.New("query budget exceeded")
	ErrBusy            = errors.New("rate limited")
	ErrUnavailable     = errors.New("unavailable")
)

type Target struct{ ID, Address string }
type Batch struct {
	Samples  []Sample
	Failures map[string]error
}
type Collector interface {
	Collect(context.Context, Target) (Batch, error)
}
type ResourceManager interface {
	Resolve(context.Context, Resource, time.Time) (owners []Resource, version string, err error)
}
type Registry interface {
	Normalize(context.Context, Sample, string) (Sample, error)
}
type Aggregator interface {
	Apply(context.Context, Batch, time.Time) (Batch, error)
}
type Stats struct{ Series, Points, Bytes, Evicted, Rejected int64 }
type Storage interface {
	Write(context.Context, []Sample) error
	Latest(context.Context, Key) (Sample, error)
	Range(ctx context.Context, key Key, startMS, endMS int64, maxPoints int) ([]Sample, error)
	Prune(ctx context.Context, cutoffsMS map[string]int64) error
	Stats(context.Context) (Stats, error)
	Close() error
}

func (s Sample) Validate() error {
	r := s.Key.Resource
	d, ok := lookup(s.Key.Metric, r.Kind)
	if !ok || !r.valid() || r.Cluster == "" || r.UID == "" || !contains(d.Sources, s.Source) || s.WindowMS < 0 || s.ObservedMS <= 0 || s.ReceivedMS <= 0 {
		return ErrInvalid
	}
	if !validLabels(d, s.Key.Labels) {
		return ErrInvalid
	}
	if s.Quality != OK && s.Reason == "" {
		return ErrInvalid
	}
	if s.Valid != nil && *s.Valid < 0 || s.Expected != nil && (*s.Expected < 0 || s.Valid != nil && *s.Valid > *s.Expected) {
		return ErrInvalid
	}
	switch s.Quality {
	case Partial:
		if s.Valid == nil || *s.Valid == 0 {
			return ErrInvalid
		}
		fallthrough
	case OK, Stale:
		if s.Value == nil || math.IsNaN(*s.Value) || math.IsInf(*s.Value, 0) || *s.Value < 0 {
			return ErrInvalid
		}
	case Missing, Unsupported, Failed:
		if s.Value != nil {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}
