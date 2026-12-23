package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
)

// This repeatable in-process probe is separate from the long-running release test.
func TestQueryLoad(t *testing.T) {
	if os.Getenv("SCRAPER_LOAD") != "1" {
		t.Skip("set SCRAPER_LOAD=1")
	}
	for _, backend := range []string{"memory", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			e := instance(t, backend)
			ctx := context.Background()
			end := time.Now().UTC().Truncate(time.Second).Add(time.Second)
			start := end.Add(-time.Hour)
			var queries []c.Query
			for i := 0; i < 1000; i++ {
				r := Resource{Cluster: "local", Kind: "Pod", Name: fmt.Sprintf("web-%d", i), Namespace: "demo", UID: fmt.Sprint(i)}
				var rows []Sample
				for j := 0; j < 120; j++ {
					at := start.Add(time.Duration(j) * 30 * time.Second)
					rows = append(rows, point(r, "cpu.usage_cores", "metrics-server", at, .2), point(r, "memory.working_set_bytes", "metrics-server", at, 2048))
				}
				must(t, e.write(ctx, rows))
				if i < 10 {
					queries = append(queries, c.Query{ID: r.UID, Resource: r, Metrics: []string{"cpu.usage_cores", "memory.working_set_bytes"}, Start: &start, End: &end, StepSeconds: 30, Reducer: "last"})
				}
			}
			realtime := queries[0]
			realtime.Start = nil
			realtime.End = nil
			realtime.StepSeconds = 0
			realtime.Reducer = ""
			for _, scenario := range []struct {
				path    string
				payload any
				points  int
			}{
				{"/api/v2/query", realtime, 2}, {"/api/v2/query/batch", c.Request{Queries: queries}, 2400},
			} {
				raw, err := json.Marshal(scenario.payload)
				must(t, err)
				samples := make(chan time.Duration, 80)
				var wg sync.WaitGroup
				for n := 0; n < 8; n++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for j := 0; j < 10; j++ {
							req := httptest.NewRequest("POST", scenario.path, strings.NewReader(string(raw)))
							req.Header.Set("Authorization", "Bearer "+token)
							w := httptest.NewRecorder()
							at := time.Now()
							e.ServeHTTP(w, req)
							elapsed := time.Since(at)
							if w.Code != 200 || strings.Count(w.Body.String(), `"quality":"ok"`) != scenario.points {
								t.Errorf("invalid response code=%d length=%d", w.Code, w.Body.Len())
								return
							}
							samples <- elapsed
						}
					}()
				}
				wg.Wait()
				close(samples)
				var durations []time.Duration
				for d := range samples {
					durations = append(durations, d)
				}
				if len(durations) != 80 {
					t.Fatal(len(durations))
				}
				sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
				t.Logf("%s n=80 points=%d p50=%v p95=%v p99=%v", backend, scenario.points, durations[39], durations[75], durations[79])
			}
		})
	}
}
