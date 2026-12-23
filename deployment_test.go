package main

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
	"text/template"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	"github.com/spf13/pflag"
	"gopkg.in/yaml.v3"
)

// Exercise this chart's template subset offline. CI additionally runs Helm itself.
func TestDeploymentTemplate(t *testing.T) {
	raw, err := os.ReadFile("deploy/metrics-scraper/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var values map[string]any
	if err = yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	file := "deploy/metrics-scraper/templates/resources.yaml"
	tmpl, err := template.New("resources.yaml").Option("missingkey=error").Funcs(template.FuncMap{"indent": func(n int, s string) string {
		pad := strings.Repeat(" ", n)
		return pad + strings.ReplaceAll(s, "\n", "\n"+pad)
	}}).ParseFiles(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"legacy", "standard", "enhanced"} {
		for _, wide := range []bool{false, true} {
			values["mode"] = mode
			values["clusterWide"] = wide
			values["allowNodeProxy"] = wide
			values["allowAPIMetrics"] = wide
			if mode == "enhanced" && wide {
				values["endpointSecret"] = "certs"
				values["tlsSecret"] = "tls"
				values["enableEtcd"] = true
				values["endpoints"] = "etcd:\n  - name: member-a\n    url: https://member:2379/metrics\n    ca: /endpoint/ca.crt\n    cert: /endpoint/cert\n    key: /endpoint/key"
			}
			var buf bytes.Buffer
			err = tmpl.Execute(&buf, map[string]any{"Values": values, "Release": map[string]string{"Name": "scraper", "Namespace": "demo"}})
			if err != nil {
				t.Fatal(err)
			}
			if !wide && strings.Contains(buf.String(), "ClusterRole") {
				t.Fatal("overprivileged role")
			}
			if mode == "standard" && !wide && os.Getenv("SCRAPER_RENDER") == "1" {
				if err = os.MkdirAll("dist", 0755); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile("dist/standard-demo.yaml", buf.Bytes(), 0644); err != nil {
					t.Fatal(err)
				}
			}
			dec := yaml.NewDecoder(&buf)
			count := 0
			for {
				var doc map[string]any
				err = dec.Decode(&doc)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				count++
				if doc["kind"] == "ConfigMap" {
					raw := doc["data"].(map[string]any)["scraper.yaml"].(string)
					path := t.TempDir() + "/config.yaml"
					if err = os.WriteFile(path, []byte(raw), 0600); err != nil {
						t.Fatal(err)
					}
					fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
					config.Register(fs, "")
					if err = fs.Parse([]string{"--config", path}); err != nil {
						t.Fatal(err)
					}
					cfg, err := config.Resolve(fs, "")
					if err != nil || cfg.Mode != mode || (cfg.Namespaces[0] == "") != wide {
						t.Fatal(raw, err)
					}
				}
			}
			if count != 7 {
				t.Fatal(count)
			}
		}
	}
}

func TestEnhancedUpgrade(t *testing.T) {
	raw, err := os.ReadFile("deployment-enhanced.yaml")
	if err != nil {
		t.Fatal(err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for _, kind := range []string{"ClusterRole", "ClusterRoleBinding", "ConfigMap", "Deployment"} {
		var obj struct {
			Kind string
			Data map[string]string
		}
		if err := dec.Decode(&obj); err != nil || obj.Kind != kind {
			t.Fatal(kind, err)
		}
		if kind != "ConfigMap" {
			continue
		}
		path := t.TempDir() + "/scraper.yaml"
		if err := os.WriteFile(path, []byte(obj.Data["scraper.yaml"]), 0600); err != nil {
			t.Fatal(err)
		}
		fs := pflag.NewFlagSet("upgrade", pflag.ContinueOnError)
		config.Register(fs, "")
		if err := fs.Parse([]string{"--config", path}); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Resolve(fs, "")
		if err != nil || cfg.Mode != "enhanced" {
			t.Fatal(err)
		}
		for _, k := range []string{"kubelet", "cadvisor", "apiserver"} {
			if cfg.Collectors[k] != "enabled" {
				t.Fatal(k)
			}
		}
	}
	if dec.Decode(new(any)) != io.EOF {
		t.Fatal("unexpected upgrade resource")
	}
}
