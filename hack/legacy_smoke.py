"""Run the stock binary with synthetic Metrics API inputs. Requires port 8000."""
import http.server
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request

root = Path(__file__).resolve().parents[1]
class Metrics(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ("/apis/metrics.k8s.io/v1beta1/nodes",
                             "/apis/metrics.k8s.io/v1beta1/pods"):
            self.send_error(404)
            return
        data = (root / "testdata" / (self.path.split("/")[-1] + ".json")).read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)


if __name__ == '__main__':
    binary = Path(sys.argv[1]).resolve()
    out = Path(sys.argv[2]).resolve()
    out.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, POD_NAMESPACE="")
    help_result = subprocess.run([binary, "--help"], env=env, capture_output=True)
    help_text = help_result.stdout + help_result.stderr
    (out / "help.txt").write_bytes(help_text)
    for flag in (b"--db-file", b"--metric-resolution", b"--metric-duration",
                 b"--namespace", b"--kubeconfig", b"--log-level", b"--logtostderr",
                 b"/tmp/metrics.db", b"1m0s", b"15m0s"):
        if flag not in help_text:
            raise RuntimeError(f"missing CLI default or flag: {flag}")


    with socket.socket() as check:
        check.bind(("0.0.0.0", 8000))
    with http.server.HTTPServer(("127.0.0.1", 0), Metrics) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        config = out / "local.json"
        config.write_text(json.dumps({
            "apiVersion": "v1", "kind": "Config", "current-context": "test",
            "contexts": [{"name": "test", "context": {"cluster": "local", "user": "test"}}],
            "users": [{"name": "test", "user": {}}],
            "clusters": [{"name": "local", "cluster": {
                "server": f"http://127.0.0.1:{server.server_port}"}}]}))
        db = out / "legacy.db"
        proc = subprocess.Popen([binary, "--kubeconfig", config, "--db-file", db,
                                 "--metric-resolution=2s"], env=env)
        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            for attempt in range(60):
                if proc.poll() is not None:
                    raise RuntimeError("scraper exited")
                time.sleep(.1)
                if not db.exists():
                    continue
                try:
                    conn = sqlite3.connect(db)
                    try:
                        if conn.execute("select count(*) from pods").fetchone()[0] >= 2:
                            break
                    finally:
                        conn.close()
                except sqlite3.OperationalError:
                    continue
            else:
                raise RuntimeError("no samples")
            for path, value in [("nodes/node-a/metrics/cpu/all", 750),
                                ("namespaces/demo/pod-list/web/metrics/cpu/all", 200),
                                ("namespaces/demo/pod-list/web/metrics/memory/all", 50331648)]:
                with opener.open("http://127.0.0.1:8000/api/v1/dashboard/" + path, timeout=3) as r:
                    data = r.read()
                    (out / (path.replace("/", "_") + ".json")).write_bytes(data)
                    if json.loads(data)["items"][0]["metricPoints"][0]["value"] != value:
                        raise RuntimeError(path)
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            server.shutdown()
    print("legacy binary smoke passed")

