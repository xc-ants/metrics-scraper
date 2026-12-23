package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"time"

	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (e *Engine) clean(o *object, kind string) error {
	o.Kind = kind
	r := o.ref(e.scope.Cluster)
	if r.UID == "" || r.Name == "" || !e.scope.Allows(r) {
		return c.ErrForbidden
	}
	o.Metadata.ManagedFields = nil
	if mirror := o.Metadata.Annotations["kubernetes.io/config.mirror"]; kind == "Pod" && len(mirror) == 32 && o.Metadata.Annotations["kubernetes.io/config.source"] == "file" {
		o.mirrorUID = mirror
	}
	o.Metadata.Annotations = nil
	o.Metadata.Labels = nil
	return nil
}

// Resume the list resourceVersion with bounded watch windows. Relist on
// compaction, unsupported watch, or a server returning a plain list.
func (e *Engine) refresh(ctx context.Context, id, kind, path string) ([]object, string, error) {
	e.mu.RLock()
	version := e.versions[id]
	cached := e.cache[id]
	e.mu.RUnlock()
	if version != "" && e.config().Budget.Timeout.Seconds() >= 3 {
		watchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		items, next, err := e.watch(watchCtx, path, kind, version, cached)
		cancel()
		if err == nil {
			return items, next, nil
		}
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
	}
	var items []object
	cursor := ""
	for {
		var list struct {
			Metadata meta.ListMeta
			Items    []object
		}
		if err := e.fetch(ctx, path+"?limit=500&continue="+url.QueryEscape(cursor), &list); err != nil {
			return nil, "", err
		}
		if list.Items == nil {
			return nil, "", errors.New("invalid resource list")
		}
		for i := range list.Items {
			if err := e.clean(&list.Items[i], kind); err != nil {
				return nil, "", err
			}
		}
		items = append(items, list.Items...)
		if len(items) > 50000 {
			return nil, "", c.ErrBudget
		}
		cursor = list.Metadata.Continue
		if cursor == "" {
			return items, list.Metadata.ResourceVersion, nil
		}
	}
}

func (e *Engine) watch(ctx context.Context, path, kind, version string, items []object) ([]object, string, error) {
	data, err := get(ctx, e.api, e.host+path+"?watch=true&allowWatchBookmarks=true&timeoutSeconds=1&resourceVersion="+url.QueryEscape(version))
	if err != nil {
		return nil, "", err
	}
	if len(data) == 0 {
		return items, version, nil
	}
	index := map[string]object{}
	for _, o := range items {
		index[string(o.Metadata.UID)] = o
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var evt struct {
			Type   string
			Object object
		}
		err = dec.Decode(&evt)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, "", err
		}
		o := evt.Object
		version = o.Metadata.ResourceVersion
		if version == "" {
			return nil, "", c.ErrInvalid
		}
		switch evt.Type {
		case "BOOKMARK":
			continue
		case "DELETED":
			delete(index, string(o.Metadata.UID))
		case "ADDED", "MODIFIED":
			if err = e.clean(&o, kind); err != nil {
				return nil, "", err
			}
			index[string(o.Metadata.UID)] = o
		default:
			return nil, "", c.ErrInvalid
		}
		if len(index) > 50000 {
			return nil, "", c.ErrBudget
		}
	}
	result := make([]object, 0, len(index))
	for _, o := range index {
		result = append(result, o)
	}
	return result, version, nil
}
