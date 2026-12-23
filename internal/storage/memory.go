package storage

import (
	"context"
	"sort"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

type ring struct {
	buf     []point
	head, n int
}

func (r *ring) get(i int) point { return r.buf[(r.head+i)%len(r.buf)] }
func (r *ring) search(at int64) int {
	return sort.Search(r.n, func(i int) bool { return r.get(i).at >= at })
}
func (r *ring) resize(size int) {
	b := make([]point, size)
	for i := 0; i < r.n; i++ {
		b[i] = r.get(i)
	}
	r.head = 0
	r.buf = b
}
func (r *ring) insert(p point) {
	if r.n == len(r.buf) {
		r.resize(2*r.n + 1)
	}
	pos := r.search(p.at)
	for i := r.n; i > pos; i-- {
		r.buf[(r.head+i)%len(r.buf)] = r.get(i - 1)
	}
	r.buf[(r.head+pos)%len(r.buf)] = p
	r.n++
}
func (r *ring) drop(n int) int64 {
	var freed int64
	for i := 0; i < n; i++ {
		freed += r.buf[r.head].cost()
		r.buf[r.head] = point{}
		r.head = (r.head + 1) % len(r.buf)
	}
	r.n -= n
	if r.n > 0 && r.n*4 < len(r.buf) {
		r.resize(r.n * 2)
	}
	return freed
}

func (s *Store) writeMemory(ctx context.Context, groups map[contract.Key]map[int64]point) error {
	st := s.stats
	for key, rows := range groups {
		r := s.rings[key]
		if r == nil {
			st.Series++
			st.Bytes += seriesCost(keyText(key))
		}
		for at, p := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			if r != nil {
				i := r.search(at)
				if i < r.n && r.get(i).at == at {
					delete(rows, at)
					continue
				}
			}
			st.Points++
			st.Bytes += p.cost()
			if !s.fits(st) {
				return contract.ErrBudget
			}
		}
	}
	// Once preflight succeeds, commit without interrupting a partial batch.
	if err := ctx.Err(); err != nil {
		return err
	}
	for key, rows := range groups {
		r := s.rings[key]
		if r == nil {
			r = &ring{}
			s.rings[key] = r
		}
		times := make([]int64, 0, len(rows))
		for at := range rows {
			times = append(times, at)
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		for _, at := range times {
			r.insert(rows[at])
		}
	}
	s.stats = st
	return nil
}
