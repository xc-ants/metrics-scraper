package storage

import (
	"sync"
	"time"
)

// Includes gate wait, decoding and I/O. Labels are fixed at call sites.
type Timing struct{ Calls, TotalUS, LastUS, MaxUS, SlowCalls int64 }
type operationTimings struct {
	mu     sync.Mutex
	values map[string]Timing
}

func (m *operationTimings) measure(op string) func() {
	start := time.Now()
	return func() {
		us := time.Since(start).Microseconds()
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.values == nil {
			m.values = map[string]Timing{}
		}
		v := m.values[op]
		v.Calls++
		v.LastUS = us
		v.TotalUS += us
		if us > v.MaxUS {
			v.MaxUS = us
		}
		if us >= 250000 {
			v.SlowCalls++
		}
		m.values[op] = v
	}
}
func (s *Store) Timings() map[string]Timing {
	s.timings.mu.Lock()
	defer s.timings.mu.Unlock()
	out := map[string]Timing{}
	for k, v := range s.timings.values {
		out[k] = v
	}
	return out
}
