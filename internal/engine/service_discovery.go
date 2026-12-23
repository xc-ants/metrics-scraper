package engine

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"

	"github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/config"
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

// Select only ready, Pod-backed addresses on the configured named TCP port.
// The API client never sends its credentials to discovered targets.
func serviceTargets(list *v1.Endpoints, ep config.Endpoint, source string) map[string]string {
	out := map[string]string{}
	if list.Name != ep.Service || list.Namespace != ep.Namespace {
		return out
	}
	for _, sub := range list.Subsets {
		for _, port := range sub.Ports {
			if port.Name != ep.PortName || port.Protocol != v1.ProtocolTCP || port.Port < 1 || port.Port > 65535 {
				continue
			}
			for _, addr := range sub.Addresses {
				ip := net.ParseIP(addr.IP)
				if ip == nil || !ip.IsGlobalUnicast() || addr.TargetRef == nil || addr.TargetRef.Kind != "Pod" || addr.TargetRef.Namespace != ep.Namespace {
					continue
				}
				key := ep.Service
				if source == "nodeExporter" {
					if addr.NodeName == nil || *addr.NodeName == "" {
						continue
					}
					key = *addr.NodeName
				}
				url := "https://" + net.JoinHostPort(ip.String(), fmt.Sprint(port.Port)) + "/metrics"
				if out[key] == "" || url < out[key] {
					out[key] = url
				}
			}
		}
	}
	return out
}

func (e *Engine) discoveryJob(source string, ep config.Endpoint) (job, error) {
	dns := ep.Service + "." + ep.Namespace + ".svc"
	rc := &rest.Config{Host: "https://" + dns, TLSClientConfig: rest.TLSClientConfig{ServerName: dns, CAFile: ep.CA, CertFile: ep.Cert, KeyFile: ep.Key}, BearerTokenFile: ep.TokenFile}
	base, err := rest.HTTPClientFor(rc)
	if err != nil {
		return job{}, err
	}
	client := &http.Client{Transport: base.Transport, CheckRedirect: noRedirect}
	path := "/api/v1/namespaces/" + ep.Namespace + "/endpoints/" + ep.Service
	return job{"discovery/" + source, "node", func(ctx context.Context) error {
		var list v1.Endpoints
		err := e.fetch(ctx, path, &list)
		jobs := map[string]job{}
		nodes := map[string]bool{}
		defer func() {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.discovered == nil {
				e.discovered = map[string]map[string]job{}
			}
			for id := range e.discovered[source] {
				if _, ok := jobs[id]; !ok {
					delete(e.states, id)
				}
			}
			e.discovered[source] = jobs
			if source == "nodeExporter" {
				e.exporterNodes = nodes
			}
		}()
		if err != nil {
			return err
		}
		targets := serviceTargets(&list, ep, source)
		if len(targets) > 256 || list.Annotations["endpoints.kubernetes.io/over-capacity"] == "truncated" {
			return c.ErrBudget
		}
		cfg := e.config()
		indexNodes := index(e.snapshot(), "Node")
		for key, address := range targets {
			resource := Resource{Kind: "Namespace", Name: ep.Namespace, UID: string(list.UID), Cluster: cfg.Cluster}
			if source == "nodeExporter" {
				obj, ok := indexNodes["/"+key]
				if !ok {
					continue
				}
				resource = obj.ref(cfg.Cluster)
				nodes[key] = true
			}
			target := address
			id := source + "/" + key + "/" + resource.UID + "/" + target
			jobs[id] = job{id, group(resource.Kind), func(run context.Context) error { return e.prom(run, client, target, source, resource) }}
		}
		if len(jobs) == 0 {
			return c.ErrNoSample
		}
		return nil
	}}, nil
}

// Return a bounded summary without endpoint names, URLs, or credentials.
func (e *Engine) collectorStatus() map[string]string {
	cfg := e.config()
	out := map[string]string{}
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, name := range []string{"kubernetes", "metricsServer", "kubelet", "cadvisor", "apiserver", "etcd", "nodeExporter", "ksm"} {
		if cfg.Collectors[name] == "disabled" {
			out[name] = "disabled"
			continue
		}
		if (name == "ksm" || name == "nodeExporter" || name == "etcd") && len(cfg.Endpoints[name]) == 0 {
			out[name] = "unconfigured"
			continue
		}
		prefix := name
		if name == "kubernetes" {
			prefix = "resources"
		}
		if name == "metricsServer" {
			prefix = "metrics"
		}
		ok := 0
		var failures []string
		for id, st := range e.states {
			if id != prefix && !strings.HasPrefix(id, prefix+"/") && id != "discovery/"+name {
				continue
			}
			if st.LastError != "" {
				failures = append(failures, st.LastError)
			} else if st.State == "available" && id != "discovery/"+name {
				ok++
			}
		}
		sort.Strings(failures)
		switch {
		case ok > 0 && len(failures) > 0:
			out[name] = "partial"
		case len(failures) > 0:
			out[name] = failures[0]
		case ok > 0:
			out[name] = "available"
		default:
			out[name] = "collecting"
		}
	}
	return out
}
