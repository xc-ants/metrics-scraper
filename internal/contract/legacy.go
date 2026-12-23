package contract

import "sort"

// LegacyMinutes projects one resolved gauge series onto UTC minutes for the
// enhanced legacy adapter. Input must already be deduplicated by source time.
func LegacyMinutes(samples []Sample) ([]Sample, error) {
	latest := map[int64]Sample{}
	for _, s := range samples {
		if s.Key != samples[0].Key || s.Validate() != nil || (s.Key.Metric != "cpu.usage_cores" && s.Key.Metric != "memory.working_set_bytes") {
			return nil, ErrInvalid
		}
		if s.Quality != OK {
			continue
		}
		minute := s.ObservedMS / 60000
		if s.ObservedMS > latest[minute].ObservedMS {
			latest[minute] = s
		}
	}
	out := make([]Sample, 0, len(latest))
	for _, s := range latest {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ObservedMS < out[j].ObservedMS })
	return out, nil
}
