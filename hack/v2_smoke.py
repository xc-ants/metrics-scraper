"""Run both V2 modes with a loopback API server and isolated database."""
import datetime
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

root = Path(__file__).resolve().parents[1]
binary = Path(sys.argv[1]).resolve()
token = secrets.token_hex(32)
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class API(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        path = self.path.split("?")[0]
        result = {"items": []}
        if path == "/api/v1/namespaces/demo/pods":
            result["items"].append({"metadata": {"uid": "uid-web", "name": "web", "namespace": "demo"},
                                    "spec": {"containers": [{"name": "app"}, {"name": "sidecar"}]},
                                    "status": {"phase": "Running"}})
        elif path == "/apis/metrics.k8s.io/v1beta1/namespaces/demo/pods":
            result = json.loads((root / "testdata/pods.json").read_bytes())
            result["items"][0]["timestamp"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(result).encode())


def run(mode, storage, upstream):
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            listen = "127.0.0.1:" + str(sock.getsockname()[1])
        (folder / "token").write_text(token, encoding="ascii")
        (folder / "client.json").write_text(json.dumps({
            "apiVersion": "v1", "kind": "Config", "current-context": "test",
            "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
            "users": [{"name": "test", "user": {}}],
            "clusters": [{"name": "test", "cluster": {
                "server": f"http://127.0.0.1:{upstream.server_port}"}}]}))
        (folder / "settings.json").write_text(json.dumps({
            "mode": mode, "storage": storage, "listen": listen, "tokenFile": "token",
            "dbFile": "test.db", "namespaces": ["demo"], "kubeconfig": "client.json",
            "policies": {"pod": {"interval": "1s"}}}))
        cmd = [binary, "--config=settings.json"]
        subprocess.run(cmd + ["--check-config"], cwd=folder, check=True, stdout=subprocess.DEVNULL)
        proc = subprocess.Popen(cmd, cwd=folder)
        try:
            query = {"id": "pod", "resource": {"kind": "Pod", "name": "web", "namespace": "demo"},
                     "metrics": ["cpu.usage_cores", "memory.working_set_bytes"]}
            def fetch(route, body=None, auth=True):
                request = urllib.request.Request("http://" + listen + route,
                                                 json.dumps(body).encode() if body else None)
                if auth:
                    request.add_header("Authorization", "Bearer " + token)
                with opener.open(request, timeout=3) as response:
                    return json.load(response)

            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError("process exited unexpectedly")
                time.sleep(.1)
                try:
                    result = fetch("/api/v2/query", query)
                except urllib.error.HTTPError:
                    raise
                except urllib.error.URLError:
                    continue
                if result["status"] == "ok":
                    break
            else:
                raise RuntimeError("timed out waiting for first sample")
            if [s["points"][0]["value"] for s in result["series"]] != [.2, 50331648]:
                raise RuntimeError(result)
            legacy = fetch("/api/v1/dashboard/namespaces/demo/pod-list/web/metrics/cpu/all")
            if legacy["items"][0]["metricPoints"][0]["value"] != 200:
                raise RuntimeError(legacy)
            for auth, ns, expected in [(False, "demo", 401), (True, "private", 403)]:
                query["resource"]["namespace"] = ns
                try:
                    fetch("/api/v2/query", query, auth)
                    raise RuntimeError("unauthorized request succeeded")
                except urllib.error.HTTPError as exc:
                    if exc.code != expected:
                        raise
            if (folder / "test.db").exists() != (storage == "sqlite"):
                raise RuntimeError("wrong storage")
            print(mode, storage, "passed")
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=8)


with ThreadingHTTPServer(("127.0.0.1", 0), API) as upstream:
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    try:
        for mode, storage in [("standard", "sqlite"), ("enhanced", "memory")]:
            run(mode, storage, upstream)
    finally:
        upstream.shutdown()


