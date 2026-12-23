package config

import (
	"time"

	"github.com/spf13/pflag"
)

func Register(fs *pflag.FlagSet, namespace string) {
	fs.String("kubeconfig", "", "The path to the kubeconfig used to connect to the Kubernetes API server and the Kubelets (defaults to in-cluster config)")
	fs.String("db-file", "/tmp/metrics.db", "What file to use as a SQLite3 database.")
	fs.Duration("metric-resolution", 1*time.Minute, "The resolution at which dashboard-metrics-scraper will poll metrics.")
	fs.Duration("metric-duration", 15*time.Minute, "The duration after which metrics are purged from the database.")
	fs.String("log-level", "info", "The log level")
	fs.Bool("logtostderr", true, "Log to stderr")
	// When running in a scoped namespace, disable Node lookup and only capture metrics for the given namespace(s)
	fs.StringSliceP("namespace", "n", []string{namespace}, "The namespace to use for all metric calls. When provided, skip node metrics. (defaults to cluster level metrics)")
	fs.String("mode", "legacy", "Runtime mode: legacy, standard or enhanced")
	fs.String("storage", "sqlite", "Storage backend: sqlite or memory")
	fs.String("config", "", "Path to a YAML configuration file")
	fs.Bool("check-config", false, "Validate and print effective settings without connecting to Kubernetes")
}
