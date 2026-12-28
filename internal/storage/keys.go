package storage

import (
	"context"
	"encoding/json"
	"sort"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

// Keys returns only authorized identities. It includes retained, deleted resources.
func (s *Store) Keys(ctx context.Context, scope contract.Scope, match func(contract.Key) bool, max int64) ([]contract.Key, error) {
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()
	return s.selectKeys(ctx, scope, match, max, nil)
}

type resourceName struct{ cluster, kind, namespace, name string }

func identity(r contract.Resource) resourceName {
	return resourceName{r.Cluster, r.Kind, r.Namespace, r.Name}
}

// Find avoids scanning unrelated series on each detail or batch query.
func (s *Store) Find(ctx context.Context, scope contract.Scope, resources []contract.Resource, match func(contract.Key) bool, max int64) ([]contract.Key, error) {
	defer s.timings.measure("find")()
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()
	if s.byName == nil {
		idx := map[resourceName][]contract.Key{}
		_, err := s.selectKeys(ctx, contract.Scope{ClusterWide: true, Cluster: scope.Cluster}, func(k contract.Key) bool {
			id := identity(k.Resource)
			idx[id] = append(idx[id], k)
			return false
		}, max, nil)
		if err != nil {
			return nil, err
		}
		s.byName = idx
	}
	seen := map[resourceName]bool{}
	subset := make([]contract.Key, 0)
	for _, r := range resources {
		if !scope.Allows(r) {
			return nil, contract.ErrForbidden
		}
		r.Cluster = scope.Cluster
		id := identity(r)
		if seen[id] {
			continue
		}
		seen[id] = true
		subset = append(subset, s.byName[id]...)
	}
	return s.selectKeys(ctx, scope, match, max, subset)
}
func (s *Store) selectKeys(ctx context.Context, scope contract.Scope, match func(contract.Key) bool, max int64, subset []contract.Key) ([]contract.Key, error) {
	var keys []contract.Key
	var scanned int64
	add := func(k contract.Key) error {
		scanned++
		if scanned > s.limit.MaxScan && s.limit.MaxScan > 0 {
			return contract.ErrBudget
		}
		if scope.Allows(k.Resource) && match(k) {
			if int64(len(keys)) >= max {
				return contract.ErrBudget
			}
			keys = append(keys, k)
		}
		return ctx.Err()
	}
	if subset != nil {
		for _, k := range subset {
			if err := add(k); err != nil {
				return nil, err
			}
		}
	} else if s.db == nil {
		for k := range s.rings {
			if err := add(k); err != nil {
				return nil, err
			}
		}
	} else {
		rows, err := s.db.QueryContext(ctx, "SELECT identity FROM v2_series")
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var b []byte
			var k contract.Key
			if err = rows.Scan(&b); err != nil {
				return nil, err
			}
			if err = json.Unmarshal(b, &k); err != nil {
				return nil, err
			}
			if err = add(k); err != nil {
				return nil, err
			}
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].Resource.UID+keys[i].Resource.Instance+keys[i].Metric+keys[i].Labels < keys[j].Resource.UID+keys[j].Resource.Instance+keys[j].Metric+keys[j].Labels
	})
	return keys, nil
}
func (s *Store) SetBudget(ctx context.Context, b config.Budget) error {
	if err := s.lock(ctx); err != nil {
		return err
	}
	defer s.unlock()
	if b.MaxSeries < s.stats.Series || b.MaxSamples < s.stats.Points || b.MaxBytes < s.stats.Bytes {
		return contract.ErrBudget
	}
	s.limit = b
	return nil
}

// Snapshot reads the latest points for periodic rollups. CROSS JOIN fixes
// SQLite's outer loop on series, avoiding one max lookup per historical point.
func (s *Store) Snapshot(ctx context.Context, accept func(contract.Key) bool) ([]contract.Sample, error) {
	defer s.timings.measure("snapshot")()
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()
	var result []contract.Sample
	add := func(k contract.Key, p point) error {
		if !accept(k) {
			return nil
		}
		if s.limit.MaxScan > 0 && int64(len(result)) >= s.limit.MaxScan {
			return contract.ErrBudget
		}
		v, err := p.sample(k)
		if err != nil {
			return err
		}
		result = append(result, v)
		return nil
	}
	if s.db == nil {
		for k, r := range s.rings {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := add(k, r.get(r.n-1)); err != nil {
				return nil, err
			}
		}
	} else {
		if s.latest != nil {
			for k, p := range s.latest {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if err := add(k, p); err != nil {
					return nil, err
				}
			}
			return result, nil
		}
		complete := false
		if !s.latestDisabled {
			s.latest = make(map[contract.Key]point)
			defer func() {
				if !complete {
					s.latest = nil
					s.latestCost = 0
				}
			}()
		}
		rows, err := s.db.QueryContext(ctx, `SELECT s.identity,p.at_ms,p.body FROM v2_series s CROSS JOIN v2_points p WHERE p.series_id=s.id
 AND p.at_ms=(SELECT max(x.at_ms) FROM v2_points x WHERE x.series_id=s.id)`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var k contract.Key
			var raw []byte
			var p point
			if err = rows.Scan(&raw, &p.at, &p.data); err != nil {
				return nil, err
			}
			if err = json.Unmarshal(raw, &k); err != nil {
				return nil, err
			}
			s.cachePoint(k, p)
			if err = add(k, p); err != nil {
				return nil, err
			}
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
		complete = true
	}
	return result, nil
}
