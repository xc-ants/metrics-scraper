"""Exercise actual SQLite writes/readback in a Linux container on a CI runner."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from http.server import HTTPServer
from legacy_smoke import Metrics

image, platform = sys.argv[1:]
with tempfile.TemporaryDirectory() as tmp, HTTPServer(("127.0.0.1", 0), Metrics) as server:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    path = Path(tmp)
    path.chmod(0o1777)
    (path / "config").write_text(json.dumps({
        "apiVersion": "v1", "kind": "Config", "current-context": "test",
        "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
        "users": [{"name": "test", "user": {}}],
        "clusters": [{"name": "test", "cluster": {
            "server": f"http://127.0.0.1:{server.server_port}"}}]}))
    import time
    import urllib.request
    name = "scraper-ci-" + str(server.server_port)
    subprocess.run(["docker", "run", "--network=host", "--platform", platform,
                    "-d", "--name", name, "-v", f"{path}:/data", image,
                    "--kubeconfig=/data/config", "--db-file=/data/db",
                    "--metric-resolution=2s"], check=True)
    try:
        for _ in range(60):
            time.sleep(1)
            try:
                with urllib.request.urlopen("http://127.0.0.1:8000/api/v1/dashboard/nodes/node-a/metrics/cpu/all",timeout=3) as r:
                    items = json.load(r)["items"]
                if items and items[0]["metricPoints"][0]["value"] == 750 and (path / "db").stat().st_size:
                    break
            except OSError:
                continue
        else:
            subprocess.run(["docker", "logs", name])
            raise RuntimeError("SQLite read/write verification failed")
    finally:
        subprocess.run(["docker","rm","-f",name],check=True)
        server.shutdown()

