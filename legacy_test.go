package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/pkg/api"
	"github.com/kubernetes-sigs/dashboard-metrics-scraper/pkg/database"
	"k8s.io/client-go/rest"
	metrics "k8s.io/metrics/pkg/client/clientset/versioned"
)

func TestLegacyBaseline(t *testing.T) {
	for _, tc := range []struct {
		name          string
		scopes, paths []string
		fail          bool
	}{
		{"cluster", []string{""}, []string{"nodes", "pods"}, false},
		{"scoped", []string{"demo"}, []string{"namespaces/demo/pods"}, false},
		{"partialFailure", []string{"demo", "denied"}, []string{"namespaces/demo/pods", "namespaces/denied/pods"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var got []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := strings.TrimPrefix(r.URL.Path, "/apis/metrics.k8s.io/v1beta1/")
				mu.Lock()
				got = append(got, path)
				mu.Unlock()
				if path == "namespaces/denied/pods" {
					http.Error(w, "denied", 403)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				http.ServeFile(w, r, filepath.Join("testdata", filepath.Base(path)+".json"))
			}))
			defer server.Close()
			client, err := metrics.NewForConfig(&rest.Config{Host: server.URL, Timeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "legacy.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err = database.CreateDatabase(db); err != nil {
				t.Fatal(err)
			}
			ttl := 15 * time.Minute
			err = update(client, db, &ttl, &tc.scopes)
			if (err != nil) != tc.fail {
				t.Fatalf("update: %v", err)
			}
			mu.Lock()
			paths := append([]string(nil), got...)
			mu.Unlock()
			if !reflect.DeepEqual(paths, tc.paths) {
				t.Fatalf("paths: %v", paths)
			}
			var count int
			if err = db.QueryRow("select count(*) from pods").Scan(&count); err != nil {
				t.Fatal(err)
			}
			if tc.fail {
				if count != 0 {
					t.Fatal("unexpected partial write")
				}
				return
			}
			if count != 2 {
				t.Fatalf("container rows: %d", count)
			}
			if tc.name != "cluster" {
				return
			}
			fixture, err := os.ReadFile("testdata/legacy.sql")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(string(fixture)); err != nil {
				t.Fatal(err)
			}
			router := mux.NewRouter()
			api.Manager(router, db)
			const prefix = "/api/v1/dashboard/"
			const pod = prefix + "namespaces/demo/pod-list/"
			for _, c := range []struct{ path, body string }{
				{prefix + "nodes/node-a/metrics/cpu/all", `{"items":[{"dataPoints":[],"metricPoints":[{"timestamp":"2026-01-01T00:00:00Z","value":750}],"metricName":"cpu","uids":["node-a"]}]}`},
				{pod + "web/metrics/cpu/all", `{"items":[{"dataPoints":[],"metricPoints":[{"timestamp":"2026-01-01T00:00:00Z","value":200},{"timestamp":"2026-01-01T00:01:00Z","value":250}],"metricName":"cpu","uids":["web"]}]}`},
				{pod + "web/metrics/memory/all", `{"items":[{"dataPoints":[],"metricPoints":[{"timestamp":"2026-01-01T00:00:00Z","value":50331648},{"timestamp":"2026-01-01T00:01:00Z","value":1024}],"metricName":"memory","uids":["web"]}]}`},
				{pod + "other/metrics/unknown/all", `{"items":[{"dataPoints":[],"metricPoints":[{"timestamp":"2026-01-01T00:00:00Z","value":4096}],"metricName":"unknown","uids":["other"]}]}`},
				{pod + "missing/metrics/cpu/all", `{"items":null}`},
				{"/not-an-api", "URL: /not-an-api"},
			} {
				w := httptest.NewRecorder()
				router.ServeHTTP(w, httptest.NewRequest("GET", c.path, nil))
				if w.Code != 200 || w.Body.String() != c.body || w.Result().Header.Get("Content-Type") != "text/plain; charset=utf-8" {
					t.Errorf("%s: %d %v %s", c.path, w.Code, w.Result().Header, w.Body.String())
				}
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("GET", pod+"web,other/metrics/cpu/all", nil))
			var list struct{ Items []struct{ UIDs []string } }
			if err = json.Unmarshal(w.Body.Bytes(), &list); err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, item := range list.Items {
				names = append(names, item.UIDs...)
			}
			sort.Strings(names)
			if strings.Join(names, ",") != "other,web" {
				t.Fatal(names)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			w = httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("GET", pod+"web/metrics/cpu/all", nil))
			if w.Code != 500 || !strings.HasPrefix(w.Body.String(), "Pod Metrics Error") {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
}
