package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func fixture(t *testing.T, name string, v any) {
	t.Helper()
	data, err := os.ReadFile("../../testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err = dec.Decode(v); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var a1, a2 any
	if json.Unmarshal(data, &a1) != nil || json.Unmarshal(b, &a2) != nil || !reflect.DeepEqual(a1, a2) {
		t.Fatalf("wire shape: %s", b)
	}
}
func TestQueryContract(t *testing.T) {
	var q Query
	fixture(t, "query", &q)
	var result Result
	fixture(t, "result", &result)
	points := result.Series[0].Points
	if result.ID != q.ID || len(points) != 2 || points[1].Value != nil || points[1].Quality != Missing || *points[0].Value != 0.5 {
		t.Fatal(result)
	}
	scope := Scope{Subject: "user", Cluster: "local", Namespaces: map[string]bool{"demo": true}}
	limits := Limits{20, 10, 2}
	check := func(want error, qs ...Query) {
		t.Helper()
		if got := (Request{qs}).Check(scope, limits); got != want {
			t.Fatalf("got %v want %v", got, want)
		}
	}
	check(nil, q)
	check(ErrInvalid, q, q)
	bad := q
	bad.ID = "other"
	bad.Resource.Namespace = "private"
	check(ErrForbidden, q, bad)
	bad = q
	bad.Resource.Cluster = "remote"
	check(ErrForbidden, bad)
	bad = q
	bad.Resource = Resource{Kind: "Node", Name: "a"}
	check(ErrForbidden, bad)
	bad = q
	bad.End = nil
	check(ErrInvalid, bad)
	bad = q
	bad.StepSeconds = 0
	check(ErrInvalid, bad)
	bad = q
	bad.Metrics = []string{"unknown"}
	check(ErrInvalid, bad)
	bad = q
	end := q.End.Add(time.Millisecond)
	bad.End = &end
	check(ErrBudget, bad)
	bad = q
	bad.ID = "second"
	check(ErrBudget, q, bad)
	bad = q
	bad.Start = nil
	bad.End = nil
	bad.Reducer = ""
	bad.StepSeconds = 0
	check(nil, bad)
	scope.Subject = ""
	check(ErrUnauthenticated, q)
}
func TestMinuteProjection(t *testing.T) {
	v := 0.2
	a := Sample{Key: Key{Resource: Resource{Cluster: "local", Kind: "Pod", Namespace: "demo", Name: "web", UID: "1"}, Metric: "cpu.usage_cores"}, ObservedMS: 60000, ReceivedMS: 60000, Source: "metrics-server", Quality: OK, Value: &v}
	b, c := a, a
	b.ObservedMS += 30000
	c.ObservedMS += 60000
	out, err := LegacyMinutes([]Sample{c, b, a})
	if err != nil || len(out) != 2 || out[0].ObservedMS != 90000 || *out[0].Value != 0.2 {
		t.Fatal(out, err)
	}
	c.Quality = Missing
	c.Reason = "no_sample"
	c.Value = nil
	out, err = LegacyMinutes([]Sample{a, c})
	if err != nil || len(out) != 1 {
		t.Fatal(out, err)
	}
	c.Value = &v
	if c.Validate() == nil {
		t.Fatal("missing with value")
	}
	b.Key.Resource.UID = "2"
	if _, err = LegacyMinutes([]Sample{a, b}); err == nil {
		t.Fatal("merged lifetimes")
	}
	a.Key.Labels = `{"arbitrary":"value"}`
	if a.Validate() == nil {
		t.Fatal("unexpected dimension")
	}
}
func TestPublicErrors(t *testing.T) {
	for err, want := range map[error]int{ErrInvalid: 400, ErrUnauthenticated: 401, ErrForbidden: 403, ErrBody: 413, ErrBudget: 422, ErrBusy: 429, ErrUnavailable: 503, errors.New("db"): 500} {
		status, body := PublicError(fmt.Errorf("secret: %w", err), "q")
		if status != want || body.RequestID != "q" || strings.Contains(body.Message, "secret") {
			t.Fatal(status, body)
		}
	}
}
func TestCatalogIntegrity(t *testing.T) {
	seen := map[string]bool{}
	for _, d := range Catalog() {
		if seen[d.Name] || d.Unit == "" || len(d.Resources) == 0 || len(d.Sources) == 0 {
			t.Fatal(d)
		}
		seen[d.Name] = true
		for _, kind := range d.Resources {
			if !KnownKind(kind) {
				t.Fatal(kind)
			}
		}
	}
	if os.Getenv("SCRAPER_RENDER") == "1" {
		b, err := json.MarshalIndent(Catalog(), "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile("../../docs/metrics.json", append(b, '\n'), 0644); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("registered metrics: %d", len(seen))
}
