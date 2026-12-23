package contract

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

func validLabels(d Definition, encoded string) bool {
	if encoded == "" {
		return d.Kind != "Histogram"
	}
	var labels map[string]string
	if len(encoded) > 1024 || json.Unmarshal([]byte(encoded), &labels) != nil || len(labels) == 0 {
		return false
	}
	for k, v := range labels {
		if !contains(d.Labels, k) || v == "" || len(v) > 128 {
			return false
		}
	}
	canonical, _ := json.Marshal(labels)
	return string(canonical) == encoded && (d.Kind != "Histogram" || labels["le"] != "")
}
func (r Resource) valid() bool {
	if r.Name == "" {
		return false
	}
	switch r.Kind {
	case "Node", "APIServer", "Cluster", "Namespace", "PV", "Etcd", "Scraper":
		return r.Namespace == "" && r.Container == "" && r.Instance == ""
	case "Pod", "Deployment", "StatefulSet", "DaemonSet", "ReplicaSet", "Job", "CronJob", "PVC", "ResourceQuota":
		return r.Namespace != "" && r.Container == "" && r.Instance == ""
	case "Container":
		return r.Namespace != "" && r.Container != ""
	}
	return false
}

type Query struct {
	ID          string     `json:"id"`
	Resource    Resource   `json:"resource"`
	Metrics     []string   `json:"metrics"`
	Start       *time.Time `json:"start,omitempty"`
	End         *time.Time `json:"end,omitempty"`
	StepSeconds int64      `json:"stepSeconds,omitempty"`
	Reducer     string     `json:"reducer,omitempty"`
}
type Point struct {
	Time     time.Time `json:"time"`
	Value    *float64  `json:"value"`
	Quality  Quality   `json:"quality"`
	Source   string    `json:"source,omitempty"`
	Reason   string    `json:"reason,omitempty"`
	Valid    *int      `json:"valid,omitempty"`
	Expected *int      `json:"expected,omitempty"`
}
type Series struct {
	Resource Resource          `json:"resource"`
	Metric   string            `json:"metric"`
	Unit     string            `json:"unit"`
	Labels   map[string]string `json:"labels,omitempty"`
	Points   []Point           `json:"points"`
}
type Result struct {
	ID     string    `json:"id"`
	Status Quality   `json:"status"`
	Series []Series  `json:"series"`
	Error  *APIError `json:"error,omitempty"`
}
type Request struct {
	Queries []Query `json:"queries"`
}
type Response struct {
	Results []Result `json:"results"`
}
type APIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"requestId"`
}

func PublicError(err error, id string) (int, APIError) {
	for _, entry := range []struct {
		cause  error
		status int
		code   string
	}{
		{ErrInvalid, 400, "invalid"}, {ErrUnauthenticated, 401, "unauthenticated"}, {ErrForbidden, 403, "forbidden"},
		{ErrBody, 413, "body_too_large"}, {ErrBudget, 422, "budget"}, {ErrBusy, 429, "busy"}, {ErrUnavailable, 503, "unavailable"}, {context.DeadlineExceeded, 503, "timeout"},
	} {
		if errors.Is(err, entry.cause) {
			return entry.status, APIError{entry.code, entry.cause.Error(), id}
		}
	}
	return 500, APIError{"internal", "internal error", id}
}

// Scope is supplied by the authentication layer, never decoded from a request.
type Scope struct {
	Subject, Cluster string
	ClusterWide      bool
	Namespaces       map[string]bool
}
type Limits struct {
	Queries, Metrics int
	Points           int64
}
type QueryEngine interface {
	Execute(context.Context, Scope, Request, Limits) (Response, error)
}

// Check rejects the entire batch before resource expansion. The engine must
// recheck cost after resolving UIDs and dimensions, before reading samples.
func (req Request) Check(scope Scope, l Limits) error {
	if scope.Subject == "" || scope.Cluster == "" {
		return ErrUnauthenticated
	}
	if len(req.Queries) == 0 {
		return ErrInvalid
	}
	if len(req.Queries) > l.Queries {
		return ErrBudget
	}
	seen := map[string]bool{}
	left := l.Points
	for _, q := range req.Queries {
		r := q.Resource
		if !r.valid() || q.ID == "" || seen[q.ID] || len(q.Metrics) == 0 {
			return ErrInvalid
		}
		seen[q.ID] = true
		if r.Cluster != "" && r.Cluster != scope.Cluster || !scope.Allows(r) {
			return ErrForbidden
		}
		if len(q.Metrics) > l.Metrics {
			return ErrBudget
		}
		names := map[string]bool{}
		for _, m := range q.Metrics {
			if _, ok := lookup(m, r.Kind); !ok || names[m] {
				return ErrInvalid
			}
			names[m] = true
		}
		windows := int64(1)
		if q.Start == nil && q.End == nil {
			if q.StepSeconds != 0 || q.Reducer != "" {
				return ErrInvalid
			}
		} else {
			if q.Start == nil || q.End == nil || q.StepSeconds <= 0 || q.StepSeconds > 9223372036 || q.Reducer != "last" || !q.Start.Before(*q.End) || q.Start.UnixMilli() < 0 || q.Start.Nanosecond()%1000000 != 0 || q.End.Nanosecond()%1000000 != 0 {
				return ErrInvalid
			}
			windows = 1 + (q.End.UnixMilli()-q.Start.UnixMilli()-1)/1000/q.StepSeconds
		}
		n := int64(len(q.Metrics))
		if windows > left/n {
			return ErrBudget
		}
		left -= windows * n
	}
	return nil
}
