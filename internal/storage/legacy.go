package storage

import (
	"context"
	"time"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

// LegacyPoint retains the original wire units (millicores or bytes).
// It intentionally has no UID, owner or observation window.
type LegacyPoint struct {
	TimeMS int64
	Value  float64
}

// BeforeCutover reads the immutable v1 prefix for an already-authorized
// resource name. The adapter reads v2 from the returned boundary onwards.
func (s *Store) BeforeCutover(ctx context.Context, k contract.Key, start, end int64, max int) ([]LegacyPoint, int64, error) {
	if err := s.lock(ctx); err != nil {
		return nil, 0, err
	}
	defer s.unlock()
	r := k.Resource
	if start >= end || max <= 0 || r.Name == "" || r.Kind != "Node" && r.Kind != "Pod" || r.Kind == "Pod" && r.Namespace == "" || r.Kind == "Node" && r.Namespace != "" || r.UID != "" || r.Container != "" || r.Instance != "" || k.Labels != "" {
		return nil, 0, contract.ErrInvalid
	}
	field := "cpu"
	switch k.Metric {
	case "cpu.usage_cores":
	case "memory.working_set_bytes":
		field = "memory"
	default:
		return nil, 0, contract.ErrInvalid
	}
	if s.cutover == 0 || start >= s.cutover {
		return nil, start, nil
	}
	if end > s.cutover {
		end = s.cutover
	}
	if start < s.cutoffs[r.Kind] {
		start = s.cutoffs[r.Kind]
	}
	if start >= end {
		return nil, end, nil
	}
	table := "nodes"
	where := "name=?"
	args := []any{r.Name}
	if r.Kind == "Pod" {
		table = "pods"
		where += " AND namespace=?"
		args = append(args, r.Namespace)
	}
	if s.limit.MaxPoints > 0 && int64(max) > s.limit.MaxPoints {
		max = int(s.limit.MaxPoints)
	}
	args = append(args, start, end)
	rows, err := s.db.QueryContext(ctx, "SELECT time,sum("+field+") FROM "+table+" WHERE "+where+" AND strftime('%s',time)*1000>=? AND strftime('%s',time)*1000<? GROUP BY time ORDER BY time", args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []LegacyPoint
	for rows.Next() {
		if len(out) >= max {
			return nil, 0, contract.ErrBudget
		}
		var at time.Time
		var value float64
		if err = rows.Scan(&at, &value); err != nil {
			return nil, 0, err
		}
		out = append(out, LegacyPoint{at.UnixMilli(), value})
	}
	if err = rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, end, nil
}
