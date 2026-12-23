"""Produce a ConfigMap merge patch on the node hosting one explicitly chosen PVC."""
import argparse
import datetime
import json
import os
import socket
import subprocess


def kube(*args):
    return json.loads(subprocess.check_output(["kubectl", "get", *args, "-o", "json"], timeout=20))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("namespace", "claim", "node", "directory"):
        parser.add_argument("--" + field, required=True)
    args = parser.parse_args()
    if args.node not in (socket.gethostname(), socket.getfqdn()):
        raise SystemExit("Run locally on the matching Kubernetes node")
    pvc = kube("pvc", args.claim, "-n", args.namespace)
    if pvc["status"]["phase"] != "Bound" or pvc["spec"].get("volumeMode") == "Block":
        raise SystemExit("Expected a bound filesystem PVC")
    pv = kube("pv", pvc["spec"]["volumeName"])
    path = pv["spec"].get("hostPath", {}).get("path")
    if not path or path != args.directory or not os.path.isabs(path) or os.path.realpath(path) != path or path == "/" or not os.path.isdir(path):
        raise SystemExit("Expected the exact non-symlink HostPath directory, other than /")
    if pv["spec"]["claimRef"]["uid"] != pvc["metadata"]["uid"]:
        raise SystemExit("Claim binding changed")
    pods = kube("pods", "-n", args.namespace, "--field-selector", "spec.nodeName=" + args.node + ",status.phase=Running")
    if not any(v.get("persistentVolumeClaim", {}).get("claimName") == args.claim for p in pods["items"] for v in p["spec"].get("volumes", [])):
        raise SystemExit("No running Pod references this claim on this node")
    node = kube("node", args.node)
    used = int(subprocess.check_output(["du", "-sx", "--block-size=1", "--", path], timeout=60).split()[0])
    row = dict(namespace=args.namespace, claim=args.claim, claimUID=pvc["metadata"]["uid"],
               volumeUID=pv["metadata"]["uid"], nodeUID=node["metadata"]["uid"], bytes=used,
               at=datetime.datetime.now(datetime.timezone.utc).isoformat())
    print(json.dumps({"data": {"hostpath-usage.json": json.dumps([row])}}))


if __name__ == "__main__":
    main()
