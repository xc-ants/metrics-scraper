"""Convert the local single-layer OCI images to separate Docker save archives."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import tarfile

import os

dist = Path(os.getenv("SCRAPER_DIST", Path(__file__).resolve().parents[1] / "dist"))
version = os.getenv("SCRAPER_VERSION", "2.0.0-rc.1")
name = "metrics-scraper"
tag = f"{name}:{version}"
base = f"{name}-{version}"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def put(archive, path, data):
    if not isinstance(data, bytes):
        data = json.dumps(data, separators=(",", ":")).encode()
    info = tarfile.TarInfo(path)
    info.size = len(data)
    archive.addfile(info, io.BytesIO(data))


def read(archive, descriptor):
    data = archive.extractfile("blobs/" + descriptor["digest"].replace(":", "/")).read()
    if len(data) != descriptor["size"] or "sha256:" + sha(data) != descriptor["digest"]:
        raise ValueError("OCI digest mismatch")
    return data


def convert(archive, descriptor):
    image = json.loads(read(archive, descriptor))
    config = json.loads(read(archive, image["config"]))
    arch = config["architecture"]
    if arch not in ("amd64", "arm64") or config["os"] != "linux" or len(image["layers"]) != 1:
        raise ValueError("unexpected platform or layer count")
    plain = gzip.decompress(read(archive, image["layers"][0]))
    layer = sha(plain)
    if config["rootfs"]["diff_ids"] != ["sha256:" + layer]:
        raise ValueError("rootfs mismatch")
    config["history"] = [{"created_by": "COPY metrics-sidecar /metrics-sidecar"}]
    cfg = json.dumps(config, separators=(",", ":")).encode()
    path = dist / f"{base}-docker-{arch}.tar"
    entry = {"Config": sha(cfg) + ".json", "RepoTags": [tag], "Layers": [layer + "/layer.tar"]}
    with tarfile.open(path, "w", format=tarfile.USTAR_FORMAT) as target:
        put(target, entry["Config"], cfg)
        put(target, layer + "/VERSION", b"1.0")
        put(target, layer + "/json", {"id": layer, "config": config["config"],
                                     "architecture": arch, "os": "linux"})
        put(target, entry["Layers"][0], plain)
        put(target, "manifest.json", [entry])
        put(target, "repositories", {name: {version: layer}})
    with tarfile.open(path) as checked:
        item, = json.load(checked.extractfile("manifest.json"))
        metadata = checked.extractfile(item["Config"]).read()
        content = checked.extractfile(item["Layers"][0]).read()
        if (sha(metadata) + ".json" != item["Config"] or item["RepoTags"] != [tag]
                or json.loads(metadata)["rootfs"]["diff_ids"] != ["sha256:" + sha(content)]):
            raise ValueError("Docker archive mismatch")
        with tarfile.open(fileobj=io.BytesIO(content)) as root:
            binary = root.extractfile("metrics-sidecar").read()
            if binary != (dist / f"{name}-linux-{arch}").read_bytes():
                raise ValueError("executable mismatch")
    return path


with tarfile.open(dist / f"{base}-oci.tar") as source:
    index, = json.load(source.extractfile("index.json"))["manifests"]
    files = [convert(source, desc) for desc in json.loads(read(source, index))["manifests"]]
checksums = "".join(f"{sha(p.read_bytes())}  {p.name}\n" for p in files)
(dist / "SHA256SUMS-docker").write_bytes(checksums.encode())
print(checksums)
