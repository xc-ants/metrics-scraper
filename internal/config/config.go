package config

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"os"
	"time"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"github.com/sirupsen/logrus"
	"github.com/spf13/pflag"
	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/util/validation"
)

type Budget struct {
	MaxDiskBytes       int64         `yaml:"maxDiskBytes"`
	MaxBytes           int64         `yaml:"maxBytes"`
	MaxSeries          int64         `yaml:"maxSeries"`
	MaxSamples         int64         `yaml:"maxSamples"`
	Recovery           int           `yaml:"recoveryPercent"`
	High               int           `yaml:"highPercent"`
	Critical           int           `yaml:"criticalPercent"`
	MaxQueries         int           `yaml:"maxQueries"`
	MaxMetrics         int           `yaml:"maxMetrics"`
	MaxPoints          int64         `yaml:"maxPoints"`
	MaxScan            int64         `yaml:"maxScan"`
	MaxConcurrent      int           `yaml:"maxConcurrent"`
	AggregateTimeout   time.Duration `yaml:"aggregateTimeout"`
	MaintenanceTimeout time.Duration `yaml:"maintenanceTimeout"`
	CollectionTimeout  time.Duration `yaml:"collectionTimeout"`
	ResourceTimeout    time.Duration `yaml:"resourceTimeout"`
	Timeout            time.Duration `yaml:"timeout"`
}

func (b Budget) QueryLimits() contract.Limits {
	return contract.Limits{Queries: b.MaxQueries, Metrics: b.MaxMetrics, Points: b.MaxPoints}
}
func (b Budget) validate() error {
	if b.MaxDiskBytes < 16<<20 {
		return fmt.Errorf("maxDiskBytes must be at least 16 MiB")
	}
	if b.MaxBytes < 16 || b.MaxSeries < 1 || b.MaxSamples < b.MaxSeries || b.MaxSamples > b.MaxBytes/16 {
		return fmt.Errorf("storage budget requires 0 < maxSeries <= maxSamples <= maxBytes/16")
	}
	if !(0 < b.Recovery && b.Recovery < b.High && b.High < b.Critical && b.Critical < 100) {
		return fmt.Errorf("require 0 < recovery < high < critical < 100")
	}
	if b.MaxConcurrent > 1024 || b.MaxQueries > 1000 || b.MaxMetrics > 1024 || b.MaxPoints > 1000000 || b.MaxScan > 10000000 || b.AggregateTimeout < 0 || b.AggregateTimeout > 5*time.Minute || b.MaintenanceTimeout < 0 || b.MaintenanceTimeout > 5*time.Minute || b.CollectionTimeout < 0 || b.CollectionTimeout > 5*time.Minute || b.ResourceTimeout < 0 || b.ResourceTimeout > 5*time.Minute || b.Timeout > 5*time.Minute {
		return fmt.Errorf("unsafe query or timeout limit")
	}
	if b.MaxQueries <= 0 || b.MaxMetrics <= 0 || b.MaxPoints <= 0 || b.MaxScan < b.MaxPoints || b.MaxConcurrent <= 0 || b.Timeout <= 0 {
		return fmt.Errorf("query limits must be positive and maxScan >= maxPoints")
	}
	return nil
}

type Policy struct {
	Interval  time.Duration `yaml:"interval"`
	Retention time.Duration `yaml:"retention"`
}
type Endpoint struct {
	Service   string `yaml:"service,omitempty"`
	Namespace string `yaml:"namespace,omitempty"`
	PortName  string `yaml:"portName,omitempty"`
	URL       string `yaml:"url"`
	Name      string `yaml:"name"`
	CA        string `yaml:"ca,omitempty"`
	Cert      string `yaml:"cert,omitempty"`
	Key       string `yaml:"key,omitempty"`
	TokenFile string `yaml:"tokenFile,omitempty"`
}
type Config struct {
	Cluster     string                `yaml:"cluster"`
	TokenFile   string                `yaml:"tokenFile,omitempty"`
	Listen      string                `yaml:"listen"`
	TLSCert     string                `yaml:"tlsCert,omitempty"`
	TLSKey      string                `yaml:"tlsKey,omitempty"`
	Endpoints   map[string][]Endpoint `yaml:"endpoints,omitempty"`
	Mode        string                `yaml:"mode"`
	Storage     string                `yaml:"storage"`
	DBFile      string                `yaml:"dbFile"`
	Kubeconfig  string                `yaml:"kubeconfig"`
	LogLevel    string                `yaml:"logLevel"`
	LogToStderr bool                  `yaml:"logToStderr"`
	Namespaces  []string              `yaml:"namespaces,omitempty"`
	Budget      Budget                `yaml:"budget"`
	Policies    map[string]Policy     `yaml:"-"`
	Collectors  map[string]string     `yaml:"collectors"`
}
type overrides struct {
	Interval  *time.Duration `yaml:"interval"`
	Retention *time.Duration `yaml:"retention"`
}
type file struct {
	Config `yaml:",inline"`
	Groups map[string]overrides `yaml:"policies"`
}

func defaults(mode string) map[string]Policy {
	if mode == "legacy" {
		p := Policy{time.Minute, 15 * time.Minute}
		return map[string]Policy{"node": p, "pod": p}
	}
	m := map[string]Policy{}
	for _, key := range []string{"cluster", "apiserver", "etcd", "scraper"} {
		m[key] = Policy{15 * time.Second, 24 * time.Hour}
	}
	for _, key := range []string{"node", "namespace", "workload"} {
		m[key] = Policy{30 * time.Second, 6 * time.Hour}
	}
	m["pod"] = Policy{30 * time.Second, time.Hour}
	m["container"] = Policy{30 * time.Second, 30 * time.Minute}
	m["pvc"] = Policy{time.Minute, 6 * time.Hour}
	return m
}

func read(path string, f *file) error {
	in, err := os.Open(path)
	if err != nil {
		return err
	}
	defer in.Close()
	const max = 1 << 20
	data, err := io.ReadAll(io.LimitReader(in, max+1))
	if err != nil {
		return err
	}
	if len(data) > max {
		return fmt.Errorf("configuration exceeds 1 MiB")
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("invalid YAML: %w", err)
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return fmt.Errorf("expected YAML mapping")
	}
	for stack := doc.Content; len(stack) > 0; {
		node := stack[0]
		stack = stack[1:]
		if node.ShortTag() == "!!null" || node.Kind == yaml.AliasNode {
			return fmt.Errorf("null and aliases are not allowed at line %d", node.Line)
		}
		stack = append(stack, node.Content...)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err = dec.Decode(f); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return fmt.Errorf("expected one YAML document")
	}
	return nil
}

// Resolve applies only flags explicitly supplied by the caller.
func Resolve(fs *pflag.FlagSet, envNamespace string) (Config, error) {
	f := file{Config: Config{Cluster: "local", Listen: ":8000", Mode: "legacy", Storage: "sqlite", DBFile: "/tmp/metrics.db", LogLevel: "info", LogToStderr: true,
		Budget: Budget{MaxDiskBytes: 2 << 30, MaxBytes: 512 << 20, MaxSeries: 300000, MaxSamples: 20000000,
			Recovery: 70, High: 80, Critical: 90,
			MaxQueries: 20, MaxMetrics: 10, MaxPoints: 50000, MaxScan: 500000, MaxConcurrent: 8, AggregateTimeout: 20 * time.Second, MaintenanceTimeout: 30 * time.Second, ResourceTimeout: 20 * time.Second, Timeout: 5 * time.Second}}}
	if fs.Changed("config") {
		path, _ := fs.GetString("config")
		if err := read(path, &f); err != nil {
			return Config{}, err
		}
	}
	c := f.Config
	for flag, dest := range map[string]*string{"mode": &c.Mode, "storage": &c.Storage, "db-file": &c.DBFile, "kubeconfig": &c.Kubeconfig, "log-level": &c.LogLevel} {
		if fs.Changed(flag) {
			*dest, _ = fs.GetString(flag)
		}
	}
	if fs.Changed("logtostderr") {
		c.LogToStderr, _ = fs.GetBool("logtostderr")
	}
	if fs.Changed("namespace") {
		c.Namespaces, _ = fs.GetStringSlice("namespace")
	} else if c.Namespaces == nil {
		c.Namespaces = []string{envNamespace}
	}
	if c.Mode != "legacy" && c.Mode != "standard" && c.Mode != "enhanced" {
		return Config{}, fmt.Errorf("invalid mode")
	}
	if c.Storage != "sqlite" && c.Storage != "memory" || c.Mode == "legacy" && c.Storage != "sqlite" {
		return Config{}, fmt.Errorf("invalid storage for mode %s", c.Mode)
	}
	if c.Storage == "sqlite" && c.DBFile == "" {
		return Config{}, fmt.Errorf("dbFile is required")
	}
	if _, err := logrus.ParseLevel(c.LogLevel); err != nil {
		return Config{}, err
	}
	if err := c.Budget.validate(); err != nil {
		return Config{}, err
	}
	if len(c.Namespaces) == 0 && (c.Mode != "legacy" || !fs.Changed("namespace")) {
		return Config{}, fmt.Errorf("empty namespace list")
	}
	seen := map[string]bool{}
	for _, ns := range c.Namespaces {
		if ns == "" && len(c.Namespaces) == 1 && envNamespace == "" && f.Namespaces == nil {
			continue
		}
		if (c.Mode != "legacy" || fs.Changed("config")) && (len(validation.IsDNS1123Label(ns)) > 0 || seen[ns]) {
			return Config{}, fmt.Errorf("invalid or duplicate namespace")
		}
		seen[ns] = true
	}
	c.Policies = defaults(c.Mode)
	for group, o := range f.Groups {
		p, ok := c.Policies[group]
		if !ok {
			return Config{}, fmt.Errorf("unsupported policy %s", group)
		}
		if o.Interval != nil {
			p.Interval = *o.Interval
		}
		if o.Retention != nil {
			p.Retention = *o.Retention
		}
		c.Policies[group] = p
	}
	for group, p := range c.Policies {
		if group == "node" || group == "pod" {
			if fs.Changed("metric-resolution") {
				p.Interval, _ = fs.GetDuration("metric-resolution")
			}
			if fs.Changed("metric-duration") {
				p.Retention, _ = fs.GetDuration("metric-duration")
			}
		}
		if p.Interval <= 0 || p.Retention <= 0 || c.Mode != "legacy" && (p.Interval < time.Second || p.Interval > 24*time.Hour || p.Retention < p.Interval) {
			return Config{}, fmt.Errorf("invalid policy for %s", group)
		}
		c.Policies[group] = p
	}
	if c.Mode == "legacy" && c.Policies["node"] != c.Policies["pod"] {
		return Config{}, fmt.Errorf("legacy requires equal node and pod policies")
	}
	if c.Cluster == "" || c.Listen == "" || (c.TLSCert == "") != (c.TLSKey == "") || len(c.Namespaces) > 128 {
		return Config{}, fmt.Errorf("invalid cluster, listener, TLS pair or namespace count")
	}
	if c.Mode == "legacy" && (c.Listen != ":8000" || c.TokenFile != "" || c.TLSCert != "" || len(c.Endpoints) > 0) {
		return Config{}, fmt.Errorf("legacy does not support enhanced listener or endpoints")
	}
	for name, list := range c.Endpoints {
		if name != "etcd" && name != "ksm" && name != "nodeExporter" && name != "apiserver" || len(list) > 256 {
			return Config{}, fmt.Errorf("invalid endpoint group")
		}
		ids := map[string]bool{}
		for _, ep := range list {
			if ep.Service != "" || ep.Namespace != "" || ep.PortName != "" {
				if (name != "nodeExporter" && name != "ksm") || len(list) != 1 || ep.URL != "" || ep.Name != "" || len(validation.IsDNS1035Label(ep.Service)) != 0 || len(validation.IsDNS1123Label(ep.Namespace)) != 0 || len(validation.IsValidPortName(ep.PortName)) != 0 || (ep.Cert == "") != (ep.Key == "") {
					return Config{}, fmt.Errorf("invalid %s Service discovery settings", name)
				}
				continue
			}
			u, e := url.Parse(ep.URL)
			if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(validation.IsDNS1123Subdomain(ep.Name)) > 0 || ids[ep.Name] || (ep.Cert == "") != (ep.Key == "") || name == "etcd" && (ep.Cert == "" || ep.CA == "") {
				return Config{}, fmt.Errorf("invalid %s endpoint or TLS settings", name)
			}
			ids[ep.Name] = true
		}
	}
	if err := c.resolveCollectors(); err != nil {
		return Config{}, err
	}
	return c, nil
}

func (c *Config) resolveCollectors() error {
	modes := map[string]string{"metricsServer": "enabled"}
	scoped := len(c.Namespaces) != 1 || c.Namespaces[0] != ""
	if c.Mode != "legacy" {
		modes["kubernetes"] = "enabled"
		for _, name := range []string{"kubelet", "cadvisor", "apiserver", "ksm", "nodeExporter", "etcd"} {
			modes[name] = "disabled"
			if c.Mode == "enhanced" && !scoped && name != "etcd" {
				modes[name] = "auto"
			}
		}
	}
	for name, state := range c.Collectors {
		if _, ok := modes[name]; !ok {
			return fmt.Errorf("unknown collector %s", name)
		}
		if state != "auto" && state != "enabled" && state != "disabled" {
			return fmt.Errorf("invalid collector state for %s", name)
		}
		if name == "metricsServer" || name == "kubernetes" {
			if state != "enabled" {
				return fmt.Errorf("%s is required", name)
			}
		} else if state != "disabled" && (scoped || name == "etcd" && (state != "enabled" || len(c.Endpoints[name]) == 0) || c.Mode == "standard" && name != "kubelet" && name != "cadvisor") {
			return fmt.Errorf("collector %s unavailable in this scope or mode", name)
		}
		if state == "enabled" && (name == "ksm" || name == "nodeExporter") && len(c.Endpoints[name]) == 0 {
			return fmt.Errorf("%s requires endpoints", name)
		}
		modes[name] = state
	}
	c.Collectors = modes
	return nil
}

// EffectiveYAML reports resolved policies in human-readable duration units.
func (c Config) EffectiveYAML() ([]byte, error) {
	if len(c.Namespaces) == 1 && c.Namespaces[0] == "" {
		c.Namespaces = nil
	}
	return yaml.Marshal(struct {
		Config   `yaml:",inline"`
		Policies map[string]Policy `yaml:"policies"`
	}{c, c.Policies})
}
