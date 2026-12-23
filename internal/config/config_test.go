package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

func resolve(t *testing.T, env, body string, args ...string) (Config, error) {
	t.Helper()
	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	Register(fs, env)
	if body != "" {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		args = append(args, "--config", path)
	}
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return Resolve(fs, env)
}
func TestModes(t *testing.T) {
	for _, tc := range []struct {
		mode                string
		interval, retention time.Duration
		kubelet             string
	}{
		{"legacy", time.Minute, 15 * time.Minute, ""},
		{"standard", 30 * time.Second, time.Hour, "disabled"},
		{"enhanced", 30 * time.Second, time.Hour, "auto"},
	} {
		var args []string
		if tc.mode != "legacy" {
			args = []string{"--mode", tc.mode}
		}
		c, err := resolve(t, "", "", args...)
		if err != nil || c.Mode != tc.mode || c.Storage != "sqlite" || c.Policies["pod"] != (Policy{tc.interval, tc.retention}) || c.Collectors["kubelet"] != tc.kubelet || c.DBFile != "/tmp/metrics.db" || !c.LogToStderr || c.Namespaces[0] != "" {
			t.Fatal(c, err)
		}
		data, err := c.EffectiveYAML()
		if err != nil {
			t.Fatal(err)
		}
		round, err := resolve(t, "", string(data))
		if err != nil || round.Mode != tc.mode || round.Policies["pod"] != c.Policies["pod"] {
			t.Fatal(round, err)
		}
	}
}
func TestPrecedence(t *testing.T) {
	c, err := resolve(t, "base", `mode: standard
storage: sqlite
namespaces: [file]
logToStderr: true
policies:
  pod: {interval: 45s, retention: 3h}
budget: {maxQueries: 7}
`, "--mode=enhanced", "--storage=memory", "-n", "demo,other", "--logtostderr=false", "--metric-resolution=1m")
	if err != nil || c.Mode != "enhanced" || c.Storage != "memory" || c.LogToStderr || len(c.Namespaces) != 2 || c.Namespaces[0] != "demo" || c.Collectors["kubelet"] != "disabled" || c.Policies["node"].Interval != time.Minute || c.Policies["pod"] != (Policy{time.Minute, 3 * time.Hour}) || c.Policies["container"].Interval != 30*time.Second || c.Budget.QueryLimits().Queries != 7 || c.Budget.Timeout != 5*time.Second {
		t.Fatal(c, err)
	}
	c, err = resolve(t, "env", "mode: enhanced")
	if err != nil || c.Namespaces[0] != "env" || c.Collectors["apiserver"] != "disabled" {
		t.Fatal(c, err)
	}
	c, err = resolve(t, "", "mode: standard\ncollectors: {kubelet: enabled}", "--metric-duration=2h")
	if err != nil || c.Collectors["kubelet"] != "enabled" || c.Policies["node"].Retention != 2*time.Hour {
		t.Fatal(c, err)
	}
}
func TestInvalid(t *testing.T) {
	for _, body := range []string{"mode: other", "mode: legacy\nstorage: memory", "unknown: true", "mode: legacy\nmode: enhanced", "---\nmode: enhanced\n---\n{}", "null", "mode: null", "namespaces: []", "namespaces: ['']", "namespaces: [test,test]", "namespaces: [Bad]", "storage: disk", "dbFile: ''", "logLevel: bogus", "policies: {pod: {interval: -1s}}", "policies: {node: {interval: 2m}}", "policies: {unknown: {}}", "budget: {maxDiskBytes: 1}", "budget: {maxBytes: 10}", "budget: {highPercent: 90}", "budget: {maxScan: 1}", "budget: {timeout: 0s}", "budget: {random: 1}", "collectors: {unknown: auto}", "collectors: {metricsServer: disabled}", "mode: enhanced\ncollectors: {etcd: enabled}", "mode: enhanced\ncollectors: {kubelet: enabled}", "mode: standard\npolicies: {pod: {retention: 1s}}"} {
		if _, err := resolve(t, "env", body); err == nil {
			t.Errorf("accepted %q", body)
		}
	}
}

func TestRC8Discovery(t *testing.T) {
	for _, target := range []string{"ksm", "nodeExporter", "etcd", "apiserver"} {
		body := "mode: enhanced\ncollectors: {" + target + ": enabled}\nendpoints:\n  " + target + ": [{namespace: monitoring, service: exporter, portName: https}]\n"
		_, err := resolve(t, "", body)
		if (err == nil) != (target == "ksm" || target == "nodeExporter") {
			t.Fatalf("%s: %v", target, err)
		}
	}
}
