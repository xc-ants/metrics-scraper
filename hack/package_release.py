"""Build the chart and a portable local RC bundle without credentials."""
from pathlib import Path
import hashlib
import tarfile
import zipfile

root = Path(__file__).resolve().parents[1]
dist = root / "dist"
version = "2.0.0-rc.1"
chart = dist / f"metrics-scraper-{version}.tgz"
bundle = dist / f"metrics-scraper-{version}.zip"
with tarfile.open(chart, "w:gz") as package:
    for relative in ("Chart.yaml", "values.yaml", "templates/resources.yaml"):
        package.add(root / "deploy/metrics-scraper" / relative, "metrics-scraper/" + relative)

files = [chart, dist / f"metrics-scraper-{version}-oci.tar", dist / "standard-demo.yaml",
         dist / "metrics-scraper-linux-amd64", dist / "metrics-scraper-linux-arm64",
         dist / "metrics-scraper-windows-amd64.exe"]
extra = [root / name for name in ("README.md", "LICENSE", "configs/standard.yaml",
          "configs/enhanced.yaml", "testdata/query.json", "testdata/result.json", "docs/metrics.json",
          "hack/legacy_smoke.py", "hack/v2_smoke.py", "testdata/pods.json", "testdata/nodes.json")]
extra.extend(sorted((root / "docs").glob("*.md")))


def checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


with zipfile.ZipFile(bundle, "w", zipfile.ZIP_DEFLATED, compresslevel=5) as z:
    entries = [(p, p.name) for p in files] + [(p, p.relative_to(root).as_posix()) for p in extra]
    for p, name in entries:
        z.write(p, name)
    z.writestr("SHA256SUMS", "".join(f"{checksum(p)}  {name}\n" for p, name in entries))
with zipfile.ZipFile(bundle) as z:
    for line in z.read("SHA256SUMS").decode().splitlines():
        expected, name = line.split("  ", 1)
        if hashlib.sha256(z.read(name)).hexdigest() != expected:
            raise ValueError(name)
(dist / "SHA256SUMS").write_text("".join(f"{checksum(p)}  {p.name}\n" for p in files + [bundle]), encoding="ascii", newline="\n")
print("Verified", len(entries), "files", bundle, checksum(bundle))
