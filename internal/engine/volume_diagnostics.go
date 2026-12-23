package engine

import (
	c "github.com/kubernetes-sigs/dashboard-metrics-scraper/internal/contract"
	"strings"
	"time"
)

// Called with e.mu read-locked. A Pod reference does not prove a successful mount.
func (e *Engine) volumeAbsenceLocked(r Resource) (c.Quality, string) {
	var claim object
	nodes := map[string]bool{}
	podsKnown := false
	for id, items := range e.cache {
		switch {
		case strings.HasPrefix(id, "resources/PVC/"):
			for _, o := range items {
				if string(o.Metadata.UID) == r.UID {
					claim = o
					break
				}
			}
		case id == "resources/Pod/" || id == "resources/Pod/"+r.Namespace:
			podsKnown = e.states[id].Failures == 0
			for _, o := range items {
				if o.Metadata.Namespace != r.Namespace || o.Status.Phase != "Running" {
					continue
				}
				for _, v := range o.Spec.Volumes {
					if ref := v.PersistentVolumeClaim; ref != nil && ref.ClaimName == r.Name {
						nodes[o.Spec.NodeName] = true
					}
				}
			}
		}
	}
	if claim.Kind == "" {
		return c.Missing, "volume_stats_unavailable"
	}
	if claim.Spec.VolumeMode == "Block" {
		return c.Unsupported, "raw_block_no_filesystem"
	}
	if claim.Status.Phase != "" && claim.Status.Phase != "Bound" {
		return c.Missing, "pvc_not_bound"
	}
	if podsKnown && len(nodes) == 0 {
		return c.Missing, "no_running_pod_reference"
	}
	for _, node := range e.cache["resources/Node/"] {
		if !nodes[node.Metadata.Name] {
			continue
		}
		for _, source := range []string{"kubelet", "volumeStats"} {
			st := e.states[source+"/"+node.Metadata.Name+"/"+string(node.Metadata.UID)]
			if time.Since(st.LastAttempt) > 2*e.config().Policies["node"].Interval {
				continue
			}
			switch st.State {
			case "permissionDenied", "timeout", "degraded", "budget":
				return c.Failed, source + "_" + st.State
			case "unsupported":
				return c.Unsupported, source + "_endpoint_unavailable"
			}
		}
	}
	for _, pv := range e.cache["resources/PV/"] {
		if pv.Metadata.Name != claim.Spec.VolumeName {
			continue
		}
		switch {
		case pv.Spec.HostPath != nil:
			return c.Missing, "hostpath_stats_unavailable"
		case pv.Spec.CSI != nil:
			return c.Missing, "csi_stats_unavailable"
		case pv.Spec.NFS != nil:
			return c.Missing, "nfs_stats_unavailable"
		case pv.Spec.Local != nil:
			return c.Missing, "local_volume_stats_unavailable"
		}
	}
	return c.Missing, "volume_stats_unavailable"
}
