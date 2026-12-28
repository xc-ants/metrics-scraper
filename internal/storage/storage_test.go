package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/pkg/database"
)

func settings(t testing.TB, backend string) config.Config {
	return config.Config{Mode: "standard", Storage: backend, DBFile: filepath.Join(t.TempDir(), "metrics.db"), Budget: config.Budget{MaxBytes: 64 << 20, MaxSeries: 10000, MaxSamples: 100000, MaxPoints: 50000}}
}
func sample(at int64) contract.Sample {
	v := float64(at)
	return contract.Sample{Key: contract.Key{Resource: contract.Resource{Cluster: "a", Kind: "Pod", Namespace: "demo", Name: "web", UID: "one"}, Metric: "cpu.usage_cores"}, ObservedMS: at, ReceivedMS: at, Source: "metrics-server", Value: &v, Quality: contract.OK, Owners: []contract.Resource{{Name: "rs"}}}
}
func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func open(t testing.TB, c config.Config) *Store {
	t.Helper()
	s, err := Open(context.Background(), c)
	must(t, err)
	t.Cleanup(func() { must(t, s.Close()) })
	return s
}
func TestBackends(t *testing.T) {
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			c := settings(t, backend)
			c.Budget.MaxSamples = 4
			c.Budget.MaxSeries = 2
			s := open(t, c)
			a, b, d := sample(10), sample(20), sample(30)
			k := a.Key
			if _, err := s.Latest(ctx, k); err != contract.ErrNoSample {
				t.Fatal(err)
			}
			must(t, s.Write(ctx, []contract.Sample{d, a, b, b}))
			*d.Value = 999
			d.Owners[0].Name = "modified"
			must(t, s.Write(ctx, []contract.Sample{d}))
			got, err := s.Latest(ctx, k)
			must(t, err)
			if !reflect.DeepEqual(got, sample(30)) {
				t.Fatal(got)
			}
			*got.Value = 777
			got.Owners[0].Name = "bad"
			rows, err := s.Range(ctx, k, 20, 31, 2)
			must(t, err)
			if !reflect.DeepEqual(rows, []contract.Sample{b, sample(30)}) {
				t.Fatal(rows)
			}
			rows, err = s.Range(ctx, k, 10, 30, 1)
			if err != contract.ErrBudget || rows != nil {
				t.Fatal(rows, err)
			}
			if _, err = s.Range(ctx, k, 1, 1, 2); err != contract.ErrInvalid {
				t.Fatal(err)
			}
			if err = s.Write(ctx, []contract.Sample{sample(40), sample(50)}); err != contract.ErrBudget {
				t.Fatal(err)
			}
			if err = s.Write(ctx, []contract.Sample{sample(40), sample(0)}); err != contract.ErrInvalid {
				t.Fatal(err)
			}
			st, err := s.Stats(ctx)
			must(t, err)
			if st.Points != 3 || st.Rejected != 2 || st.Series != 1 || st.Bytes <= 0 {
				t.Fatal(st)
			}
			cancelCtx, cancel := context.WithCancel(ctx)
			cancel()
			if err = s.Write(cancelCtx, []contract.Sample{a}); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if _, err = s.Range(cancelCtx, k, 1, 40, 3); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			must(t, s.Prune(ctx, map[string]int64{"Pod": 20}))
			if err = s.Write(ctx, []contract.Sample{a}); err != contract.ErrInvalid {
				t.Fatal(err)
			}
			must(t, s.Write(ctx, []contract.Sample{sample(40), sample(25)}))
			rows, err = s.Range(ctx, k, 20, 41, 4)
			must(t, err)
			if !reflect.DeepEqual(rows, []contract.Sample{b, sample(25), sample(30), sample(40)}) {
				t.Fatal(rows)
			}
			must(t, s.Close())
			must(t, s.Close())
			if _, err = s.Latest(ctx, k); err != contract.ErrUnavailable {
				t.Fatal(err)
			}
			s = open(t, c)
			if backend == "sqlite" {
				st, err = s.Stats(ctx)
				must(t, err)
				if st.Points != 4 {
					t.Fatal(st)
				}
				if err = s.Write(ctx, []contract.Sample{a}); err != contract.ErrInvalid {
					t.Fatal(err)
				}
			} else if _, err = s.Latest(ctx, k); err != contract.ErrNoSample {
				t.Fatal(err)
			}
			must(t, s.Prune(ctx, map[string]int64{"Pod": 41}))
			st, err = s.Stats(ctx)
			must(t, err)
			if st.Points != 0 || st.Series != 0 || st.Bytes != 0 {
				t.Fatal(st)
			}
		})
	}
}
func TestConcurrent(t *testing.T) {
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			s := open(t, settings(t, backend))
			ctx := context.Background()
			var wg sync.WaitGroup
			for w := 0; w < 4; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for i := 1; i <= 25; i++ {
						v := sample(int64(id*25 + i))
						if err := s.Write(ctx, []contract.Sample{v}); err != nil {
							t.Error(err)
							return
						}
						if _, err := s.Range(ctx, v.Key, 1, 101, 100); err != nil {
							t.Error(err)
						}
						if err := s.Prune(ctx, map[string]int64{"Pod": 1}); err != nil {
							t.Error(err)
						}
					}
				}(w)
			}
			wg.Wait()
			st, err := s.Stats(ctx)
			must(t, err)
			if st.Points != 100 {
				t.Fatal(st)
			}
		})
	}
}
func seed(t *testing.T, path string) *sql.DB {
	db, err := sql.Open("sqlite3", path)
	must(t, err)
	must(t, database.CreateDatabase(db))
	_, err = db.Exec("INSERT INTO pods VALUES('one','web','demo','app','125','1024','0','2026-01-01 00:00:00')")
	must(t, err)
	return db
}
func TestMigration(t *testing.T) {
	c := settings(t, "sqlite")
	ctx := context.Background()
	db := seed(t, c.DBFile)
	// A conflicting index forces failure midway through transactional DDL.
	_, err := db.Exec("CREATE INDEX v2_kind ON nodes(name)")
	must(t, err)
	must(t, db.Close())
	if s, e := Open(ctx, c); e == nil {
		s.Close()
		t.Fatal("unexpected migration")
	}
	db, err = sql.Open("sqlite3", c.DBFile)
	must(t, err)
	var n int
	must(t, db.QueryRow("SELECT count(*) FROM sqlite_master WHERE name='v2_meta'").Scan(&n))
	if n != 0 {
		t.Fatal("partial schema")
	}
	_, err = db.Exec("DROP INDEX v2_kind")
	must(t, err)
	must(t, db.Close())
	s := open(t, c)
	must(t, s.Write(ctx, []contract.Sample{sample(10)}))
	must(t, s.Close())
	files, err := filepath.Glob(c.DBFile + ".pre-v2-*.db")
	must(t, err)
	if len(files) != 2 {
		t.Fatal(files)
	}
	for _, name := range append(files, c.DBFile) {
		db, err = sql.Open("sqlite3", name)
		must(t, err)
		must(t, database.CreateDatabase(db))
		must(t, db.QueryRow("SELECT sum(cpu) FROM pods WHERE namespace='demo'").Scan(&n))
		if n != 125 {
			t.Fatal(n)
		}
		must(t, db.Close())
	}
	db, err = sql.Open("sqlite3", c.DBFile)
	must(t, err)
	_, err = db.Exec("UPDATE v2_meta SET version=99")
	must(t, err)
	must(t, db.Close())
	if s, err = Open(ctx, c); err == nil {
		s.Close()
		t.Fatal("unknown version")
	}
}

func BenchmarkMemory(b *testing.B) {
	for _, count := range []int{1, 120} {
		b.Run(fmt.Sprintf("points-%d", count), func(b *testing.B) {
			c := settings(b, "memory")
			batch := make([]contract.Sample, count)
			for i := range batch {
				batch[i] = sample(int64(i + 1))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s, err := Open(context.Background(), c)
				must(b, err)
				must(b, s.Write(context.Background(), batch))
				b.ReportMetric(float64(s.stats.Bytes), "charged-B/series")
				must(b, s.Close())
			}
		})
	}
}
func TestPrefix(t *testing.T) {
	c := settings(t, "sqlite")
	ctx := context.Background()
	db := seed(t, c.DBFile)
	_, err := db.Exec("INSERT INTO pods VALUES('other','web','private','app','999','0','0','2026-01-01 00:00:00')")
	must(t, err)
	must(t, db.Close())
	s := open(t, c)
	s.cutover = 1767225601000
	key := sample(1).Key
	key.Resource.UID = ""
	rows, next, err := s.BeforeCutover(ctx, key, 0, s.cutover+1, 10)
	must(t, err)
	if len(rows) != 1 || rows[0].Value != 125 || rows[0].TimeMS != 1767225600000 || next != s.cutover {
		t.Fatal(rows, next)
	}
	key.Resource.UID = "one"
	if _, _, err = s.BeforeCutover(ctx, key, 0, s.cutover, 10); err != contract.ErrInvalid {
		t.Fatal(err)
	}
}
func TestLimitsAndPrune(t *testing.T) {
	for _, backend := range []string{"sqlite", "memory"} {
		t.Run(backend, func(t *testing.T) {
			c := settings(t, backend)
			c.Budget.MaxSeries = 1
			s := open(t, c)
			ctx := context.Background()
			a, b := sample(1), sample(2)
			b.Key.Resource.UID = "second"
			if err := s.Write(ctx, []contract.Sample{a, b}); err != contract.ErrBudget {
				t.Fatal(err)
			}
			st, err := s.Stats(ctx)
			must(t, err)
			if st.Series != 0 {
				t.Fatal(st)
			}
			if backend == "sqlite" {
				s.limit.MaxDiskBytes = 1024
				if err = s.Write(ctx, []contract.Sample{a}); err != contract.ErrBudget {
					t.Fatal(err)
				}
				s.limit.MaxDiskBytes = 16 << 20
			}
			s.limit.MaxBytes = 128
			if err = s.Write(ctx, []contract.Sample{a}); err != contract.ErrBudget {
				t.Fatal(err)
			}
			s.limit.MaxBytes = 64 << 20
			var points []contract.Sample
			for i := 1; i <= 1200; i++ {
				points = append(points, sample(int64(i)))
			}
			must(t, s.Write(ctx, points))
			must(t, s.Prune(ctx, map[string]int64{"Node": 2000, "Pod": 1199}))
			must(t, s.Prune(ctx, map[string]int64{"Pod": 1}))
			st, err = s.Stats(ctx)
			must(t, err)
			if st.Evicted != 1198 || st.Points != 2 {
				t.Fatal(st)
			}
			if err = s.Write(ctx, []contract.Sample{a}); err != contract.ErrInvalid {
				t.Fatal(err)
			}
		})
	}
}
func TestSQLitePlanAndRollback(t *testing.T) {
	ctx := context.Background()
	c := settings(t, "sqlite")
	s := open(t, c)
	must(t, s.Write(ctx, []contract.Sample{sample(1)}))
	rows, err := s.db.QueryContext(ctx, "EXPLAIN QUERY PLAN SELECT at_ms,body FROM v2_points WHERE series_id=(SELECT id FROM v2_series WHERE identity=?) AND at_ms>=? AND at_ms<? ORDER BY at_ms", keyText(sample(1).Key), 0, 10)
	must(t, err)
	var plans string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		must(t, rows.Scan(&id, &parent, &unused, &detail))
		plans += detail + "\n"
	}
	must(t, rows.Err())
	must(t, rows.Close())
	t.Log(plans)
	if !strings.Contains(plans, "SEARCH v2_points") || !strings.Contains(plans, "SEARCH v2_series") {
		t.Fatal("expected indexed lookups")
	}
	_, err = s.db.Exec("CREATE TRIGGER fail_write BEFORE INSERT ON v2_points WHEN NEW.at_ms=3 BEGIN SELECT RAISE(ABORT,'injected'); END")
	must(t, err)
	if err = s.Write(ctx, []contract.Sample{sample(2), sample(3)}); err == nil {
		t.Fatal("expected failure")
	}
	got, err := s.Latest(ctx, sample(1).Key)
	must(t, err)
	if got.ObservedMS != 1 {
		t.Fatal("partial commit")
	}
	st, err := s.Stats(ctx)
	must(t, err)
	if st.Points != 1 {
		t.Fatal(st)
	}
}

func TestCancelledWait(t *testing.T) {
	ctx := context.Background()
	s := open(t, settings(t, "memory"))
	must(t, s.lock(ctx))
	defer s.unlock()
	expired, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if _, err := s.Stats(expired); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
func TestDiscoveryAndLimits(t *testing.T) {
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			cfg := settings(t, backend)
			s := open(t, cfg)
			scope := contract.Scope{Cluster: "a", Subject: "test", Namespaces: map[string]bool{"demo": true}}
			a, b, d := sample(5), sample(10), sample(12)
			d.Key.Resource.Namespace = "private"
			d.Key.Resource.UID = "hidden"
			must(t, s.Write(ctx, []contract.Sample{a, b, d}))
			all := func(contract.Key) bool { return true }
			keys, err := s.Keys(ctx, scope, all, 10)
			must(t, err)
			if len(keys) != 1 {
				t.Fatal(keys)
			}
			if _, err = s.Keys(ctx, scope, all, 0); err != contract.ErrBudget {
				t.Fatal(err)
			}
			if _, err = s.Find(ctx, scope, []contract.Resource{d.Key.Resource}, all, 10); err != contract.ErrForbidden {
				t.Fatal(err)
			}
			find := func(want int) {
				t.Helper()
				keys, err := s.Find(ctx, scope, []contract.Resource{a.Key.Resource, a.Key.Resource}, all, 10)
				must(t, err)
				if len(keys) != want {
					t.Fatal(keys)
				}
			}
			find(1)
			newer := sample(20)
			newer.Key.Resource.UID = "new"
			must(t, s.Write(ctx, []contract.Sample{newer}))
			find(2)
			snapshot, err := s.Snapshot(ctx, func(k contract.Key) bool { return k.Resource.UID == "one" })
			must(t, err)
			if len(snapshot) != 1 || snapshot[0].ObservedMS != 10 {
				t.Fatal(snapshot)
			}
			budget := cfg.Budget
			budget.MaxSeries = 1
			if err = s.SetBudget(ctx, budget); err != contract.ErrBudget {
				t.Fatal(err)
			}
			budget = cfg.Budget
			budget.MaxScan = 1
			must(t, s.SetBudget(ctx, budget))
			if _, err = s.Snapshot(ctx, all); err != contract.ErrBudget {
				t.Fatal(err)
			}
			if _, err = s.Keys(ctx, scope, all, 10); err != contract.ErrBudget {
				t.Fatal(err)
			}
			must(t, s.SetBudget(ctx, cfg.Budget))
			must(t, s.Prune(ctx, map[string]int64{"Pod": 19}))
			find(1)
			cancelled, stop := context.WithCancel(ctx)
			stop()
			if _, err = s.Snapshot(cancelled, all); err == nil {
				t.Fatal()
			}
			if _, err = s.Find(cancelled, scope, nil, all, 10); err == nil {
				t.Fatal()
			}
			if _, err = s.Keys(cancelled, scope, all, 10); err == nil {
				t.Fatal()
			}
			if err = s.SetBudget(cancelled, budget); err == nil {
				t.Fatal()
			}
		})
	}
}

func TestSQLiteLatestIndex(t *testing.T) {
	ctx := context.Background()
	cfg := settings(t, "sqlite")
	cfg.Budget.MaxSamples = 3
	cfg.Budget.MaxSeries = 3
	s := open(t, cfg)
	first := sample(100)
	must(t, s.Write(ctx, []contract.Sample{first}))
	_, err := s.Snapshot(ctx, func(contract.Key) bool { return false })
	must(t, err)
	if len(s.latest) != 1 {
		t.Fatal("incomplete index")
	}
	check := func(at int64) {
		t.Helper()
		got, err := s.Latest(ctx, first.Key)
		must(t, err)
		if got.ObservedMS != at || *got.Value != float64(at) {
			t.Fatal(got)
		}
		*got.Value = 0
		all, err := s.Snapshot(ctx, func(contract.Key) bool { return true })
		must(t, err)
		if len(all) != 1 || *all[0].Value != float64(at) {
			t.Fatal(all)
		}
	}
	dup := sample(100)
	*dup.Value = 999
	must(t, s.Write(ctx, []contract.Sample{dup, sample(90)}))
	check(100)
	must(t, s.Write(ctx, []contract.Sample{sample(110)}))
	check(110)
	if err = s.Write(ctx, []contract.Sample{sample(120)}); !errors.Is(err, contract.ErrBudget) {
		t.Fatal(err)
	}
	check(110)
	must(t, s.Prune(ctx, map[string]int64{"Pod": 110}))
	check(110)
	must(t, s.Prune(ctx, map[string]int64{"Pod": 111}))
	if _, err = s.Latest(ctx, first.Key); !errors.Is(err, contract.ErrNoSample) {
		t.Fatal(err)
	}
	must(t, s.Write(ctx, []contract.Sample{sample(130)}))
	check(130)
}

func BenchmarkSQLiteRollup(b *testing.B) {
	ctx := context.Background()
	cfg := settings(b, "sqlite")
	cfg.Budget.MaxSeries = 30000
	s := open(b, cfg)
	batch := make([]contract.Sample, 1000)
	for i := 0; i < 24; i++ {
		for j := range batch {
			batch[j] = sample(100)
			batch[j].Key.Resource.UID = fmt.Sprintf("pod-%d", i*1000+j)
		}
		must(b, s.Write(ctx, batch))
	}
	for _, mode := range []string{"cold", "warm"} {
		b.Run(mode, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if mode == "cold" {
					s.latest = nil
					s.latestCost = 0
				}
				rows, err := s.Snapshot(ctx, func(k contract.Key) bool { return k.Resource.Kind == "Pod" })
				must(b, err)
				if len(rows) != 24000 {
					b.Fatal(len(rows))
				}
			}
		})
	}
}
