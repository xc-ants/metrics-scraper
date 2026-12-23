package storage

import (
	"context"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestSQLiteScale(t *testing.T) {
	if os.Getenv("SCRAPER_SCALE") != "1" {
		t.Skip("set SCRAPER_SCALE=1")
	}
	cfg := settings(t, "sqlite")
	cfg.Budget.MaxSamples = 1000000
	cfg.Budget.MaxBytes = 512 << 20
	s := open(t, cfg)
	ctx := context.Background()
	const series = 7534
	for i := 0; i < series; i += 100 {
		batch := make([]contract.Sample, 0, 6500)
		for j := i; j < i+100 && j < series; j++ {
			for at := 1; at <= 65; at++ {
				v := sample(int64(at))
				v.Key.Resource.UID = strconv.Itoa(j)
				batch = append(batch, v)
			}
		}
		must(t, s.Write(ctx, batch))
	}
	must(t, s.Close())
	s = open(t, cfg)
	t.Logf("series=%d points=%d bytes=%d", s.stats.Series, s.stats.Points, s.stats.Bytes)
	for i := 0; i < 4; i++ {
		start := time.Now()
		rows, err := s.Snapshot(ctx, func(contract.Key) bool { return true })
		must(t, err)
		t.Logf("snapshot %d: %v", i, time.Since(start))
		if len(rows) != series {
			t.Fatal(len(rows))
		}
		for _, v := range rows {
			if v.ObservedMS != 65 {
				t.Fatal(v)
			}
		}
	}
	start := time.Now()
	timed, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 3; i++ {
			rows, err := s.Snapshot(timed, func(contract.Key) bool { return true })
			if err != nil {
				done <- err
				return
			}
			if len(rows) != series {
				done <- contract.ErrInvalid
				return
			}
		}
		done <- nil
	}()
	must(t, s.Prune(ctx, map[string]int64{"Pod": 3}))
	t.Logf("prune: %v", time.Since(start))
	must(t, <-done)
	t.Logf("prune plus three snapshots: %v", time.Since(start))
	var fromDisk contract.Stats
	must(t, loadStats(ctx, s.db, &fromDisk))
	if fromDisk.Points != s.stats.Points || fromDisk.Bytes != s.stats.Bytes || fromDisk.Series != s.stats.Series {
		t.Fatal(fromDisk, s.stats)
	}
	if s.stats.Points != series*63 {
		t.Fatal(s.stats)
	}
}
