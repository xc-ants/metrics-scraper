package engine

import (
	"encoding/json"
	"io"
	"os"
	"time"
)

type usageReading struct {
	Namespace, Claim, ClaimUID, VolumeUID, NodeUID string
	At                                             time.Time
	Bytes                                          *uint64
}

// Optional administrator readings. Never traverse a host path in the scraper.
func hostPathSamples(file string, missing, pvs map[string]object, node Resource, now time.Time) []Sample {
	f, err := os.Open(file)
	if err != nil {
		return nil
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 65537))
	var readings []usageReading
	if err != nil || len(raw) > 65536 || json.Unmarshal(raw, &readings) != nil {
		return nil
	}
	var rows []Sample
	seen := map[string]bool{}
	for _, r := range readings {
		if r.Bytes == nil || r.NodeUID == "" || node.UID != r.NodeUID || r.At.After(now) || now.Sub(r.At) > 5*time.Minute {
			continue
		}
		key := r.Namespace + "/" + r.Claim
		pvc, ok := missing[key]
		if !ok || seen[key] || pvc.Status.Phase != "Bound" || pvc.Spec.VolumeMode == "Block" || r.ClaimUID == "" || string(pvc.Metadata.UID) != r.ClaimUID {
			continue
		}
		pv, ok := pvs["/"+pvc.Spec.VolumeName]
		if !ok || pv.Spec.HostPath == nil || r.VolumeUID == "" || string(pv.Metadata.UID) != r.VolumeUID {
			continue
		}
		seen[key] = true
		for _, o := range []object{pvc, pv} {
			rows = append(rows, point(o.ref(node.Cluster), "storage.used_bytes", "hostpath", r.At, float64(*r.Bytes)))
		}
	}
	return rows
}
