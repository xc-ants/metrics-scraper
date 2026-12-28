package storage

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

// Store serializes state transitions. Waiting for a writer is cancellable.
type Store struct {
	timings operationTimings
	// Complete SQLite latest-point index, protected by gate. Nil before warm-up or over budget.
	latest         map[contract.Key]point
	latestCost     int64
	latestDisabled bool
	byName         map[resourceName][]contract.Key
	path           string
	gate           chan struct{}
	closed         bool
	limit          config.Budget
	stats          contract.Stats
	db             *sql.DB
	rings          map[contract.Key]*ring
	cutoffs        map[string]int64
	cutover        int64
}

var _ contract.Storage = (*Store)(nil)

func Open(ctx context.Context, c config.Config) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.Mode != "standard" && c.Mode != "enhanced" || c.Budget.MaxSamples < 1 || c.Budget.MaxSeries < 1 || c.Budget.MaxBytes < 1 {
		return nil, contract.ErrInvalid
	}
	s := &Store{gate: make(chan struct{}, 1), limit: c.Budget, cutoffs: map[string]int64{}}
	switch c.Storage {
	case "memory":
		s.rings = make(map[contract.Key]*ring)
	case "sqlite":
		if err := s.openSQL(ctx, c.DBFile); err != nil {
			return nil, err
		}
	default:
		return nil, contract.ErrInvalid
	}
	return s, nil
}
func (s *Store) lock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.gate <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		s.unlock()
		return err
	}
	if s.closed {
		s.unlock()
		return contract.ErrUnavailable
	}
	return nil
}
func (s *Store) unlock() { <-s.gate }
func (s *Store) Close() error {
	s.gate <- struct{}{}
	defer s.unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.byName = nil
	s.rings = nil
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}
func (s *Store) Stats(ctx context.Context) (contract.Stats, error) {
	if err := s.lock(ctx); err != nil {
		return contract.Stats{}, err
	}
	defer s.unlock()
	return s.stats, nil
}

// Keep identity out of each point. A serialized payload owns all mutable values.
type payload struct {
	Received        int64
	Window          int64 `json:",omitempty"`
	Estimated       bool  `json:",omitempty"`
	Source          string
	Value           *float64
	Quality         contract.Quality
	Reason          string `json:",omitempty"`
	Valid, Expected *int
	Owners          []contract.Resource `json:",omitempty"`
}
type point struct {
	at   int64
	data []byte
}

func (p point) sample(k contract.Key) (contract.Sample, error) {
	var v payload
	if err := json.Unmarshal(p.data, &v); err != nil {
		return contract.Sample{}, err
	}
	return contract.Sample{Key: k, ObservedMS: p.at, ReceivedMS: v.Received, WindowMS: v.Window, EstimatedTime: v.Estimated, Source: v.Source, Value: v.Value, Quality: v.Quality, Reason: v.Reason, Valid: v.Valid, Expected: v.Expected, Owners: v.Owners}, nil
}
func keyText(k contract.Key) string { b, _ := json.Marshal(k); return string(b) }

// Charge both backends equally, including headroom for map and ring capacity.
func seriesCost(key string) int64 { return int64(len(key)) + 512 }
func (p point) cost() int64       { return int64(len(p.data)) + 80 }
func (s *Store) Write(ctx context.Context, batch []contract.Sample) error {
	defer s.timings.measure("write")()
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock()
	if len(batch) == 0 {
		return nil
	}
	grouped := map[contract.Key]map[int64]point{}
	var staged int64
	for _, v := range batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		if v.Validate() != nil || v.ObservedMS < s.cutoffs[v.Key.Resource.Kind] || len(v.Owners) > 32 || len(v.Reason) > 1024 {
			return contract.ErrInvalid
		}
		rows := grouped[v.Key]
		if rows == nil {
			key := keyText(v.Key)
			if len(key) > 8192 || !validKey(v.Key, key) {
				return contract.ErrInvalid
			}
			staged += seriesCost(key)
			rows = map[int64]point{}
			grouped[v.Key] = rows
		}
		if _, ok := rows[v.ObservedMS]; ok {
			continue
		}
		data, err := json.Marshal(payload{v.ReceivedMS, v.WindowMS, v.EstimatedTime, v.Source, v.Value, v.Quality, v.Reason, v.Valid, v.Expected, v.Owners})
		if err != nil {
			return err
		}
		p := point{v.ObservedMS, data}
		staged += p.cost()
		if staged > s.limit.MaxBytes {
			s.stats.Rejected += int64(len(batch))
			return contract.ErrBudget
		}
		rows[p.at] = p
	}
	before := s.stats.Series
	defer func() {
		if s.stats.Series != before {
			s.byName = nil
		}
	}()
	var err error
	if s.db != nil {
		if err = s.diskRoom(ctx); err == nil {
			err = s.writeSQL(ctx, grouped)
			if err == nil && s.latest != nil {
				for k, rows := range grouped {
					for _, p := range rows {
						if old, ok := s.latest[k]; !ok || p.at > old.at {
							s.cachePoint(k, p)
						}
					}
				}
			}
		}
	} else {
		err = s.writeMemory(ctx, grouped)
	}
	if err == contract.ErrBudget {
		s.stats.Rejected += int64(len(batch))
	}
	return err
}
func validKey(k contract.Key, encoded string) bool {
	var decoded contract.Key
	return json.Unmarshal([]byte(encoded), &decoded) == nil && decoded == k
}
func (s *Store) fits(st contract.Stats) bool {
	return st.Points <= s.limit.MaxSamples && st.Series <= s.limit.MaxSeries && st.Bytes <= s.limit.MaxBytes
}

func (s *Store) cachePoint(k contract.Key, p point) {
	if s.latest == nil {
		return
	}
	if old, ok := s.latest[k]; ok {
		s.latestCost -= old.cost()
	} else {
		s.latestCost += seriesCost(keyText(k))
	}
	s.latestCost += p.cost()
	if s.latestCost > 32<<20 || s.latestCost > s.limit.MaxBytes || len(s.latest) >= 65536 {
		s.latest = nil
		s.latestCost = 0
		s.latestDisabled = true
		return
	}
	s.latest[k] = p
}
func (s *Store) Latest(ctx context.Context, k contract.Key) (contract.Sample, error) {
	defer s.timings.measure("latest")()
	if err := s.lock(ctx); err != nil {
		return contract.Sample{}, err
	}
	defer s.unlock()
	if s.db != nil && !validKey(k, keyText(k)) {
		return contract.Sample{}, contract.ErrInvalid
	}
	var p point
	if s.db != nil {
		if s.latest != nil {
			cached, ok := s.latest[k]
			if !ok {
				return contract.Sample{}, contract.ErrNoSample
			}
			return cached.sample(k)
		}
		err := s.db.QueryRowContext(ctx, "SELECT at_ms,body FROM v2_points WHERE series_id=(SELECT id FROM v2_series WHERE identity=?) ORDER BY at_ms DESC LIMIT 1", keyText(k)).Scan(&p.at, &p.data)
		if err == sql.ErrNoRows {
			return contract.Sample{}, contract.ErrNoSample
		}
		if err != nil {
			return contract.Sample{}, err
		}
	} else {
		r := s.rings[k]
		if r == nil {
			return contract.Sample{}, contract.ErrNoSample
		}
		p = r.get(r.n - 1)
	}
	return p.sample(k)
}
func (s *Store) Range(ctx context.Context, k contract.Key, start, end int64, max int) ([]contract.Sample, error) {
	defer s.timings.measure("range")()
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()
	if start >= end || max < 1 || s.db != nil && !validKey(k, keyText(k)) {
		return nil, contract.ErrInvalid
	}
	if s.limit.MaxPoints > 0 && int64(max) > s.limit.MaxPoints {
		max = int(s.limit.MaxPoints)
	}
	if s.db != nil {
		return s.rangeSQL(ctx, k, start, end, max)
	}
	out := []contract.Sample{}
	r := s.rings[k]
	if r == nil {
		return out, nil
	}
	lo, hi := r.search(start), r.search(end)
	if hi-lo > max {
		return nil, contract.ErrBudget
	}
	for i := lo; i < hi; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, err := r.get(i).sample(k)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}
func (s *Store) Prune(ctx context.Context, cutoffs map[string]int64) error {
	defer s.timings.measure("prune")()
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock()
	before := s.stats.Series
	defer func() {
		if s.stats.Series != before {
			s.byName = nil
		}
	}()
	next := map[string]int64{}
	for kind, ms := range cutoffs {
		if !contract.KnownKind(kind) || ms < 0 {
			return contract.ErrInvalid
		}
		if ms > s.cutoffs[kind] {
			next[kind] = ms
		}
	}
	if len(next) == 0 {
		return nil
	}
	if s.db != nil {
		if err := s.pruneSQL(ctx, next); err != nil {
			return err
		}
		for k, p := range s.latest {
			if cutoff, ok := next[k.Resource.Kind]; ok && p.at < cutoff {
				delete(s.latest, k)
				s.latestCost -= p.cost() + seriesCost(keyText(k))
			}
		}
	} else {
		type removal struct {
			key contract.Key
			n   int
		}
		var pending []removal
		for k, r := range s.rings {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := r.search(next[k.Resource.Kind])
			if n == 0 {
				continue
			}
			pending = append(pending, removal{k, n})
		}
		for _, item := range pending {
			k, n := item.key, item.n
			r := s.rings[k]
			s.stats.Points -= int64(n)
			s.stats.Evicted += int64(n)
			s.stats.Bytes -= r.drop(n)
			if r.n == 0 {
				delete(s.rings, k)
				s.stats.Series--
				s.stats.Bytes -= seriesCost(keyText(k))
			}
		}
	}
	for k, v := range next {
		s.cutoffs[k] = v
	}
	return nil
}
