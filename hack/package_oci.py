"""Package externally built, static linux/amd64 and linux/arm64 executables as an OCI archive."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import struct
import tarfile

import os

dist = Path(os.getenv("SCRAPER_DIST", Path(__file__).resolve().parents[1] / "dist"))
version = os.getenv("SCRAPER_VERSION", "2.0.0-rc.1")
archive = dist / f"metrics-scraper-{version}-oci.tar"
media = "application/vnd.oci.image."
tag = f"metrics-scraper:{version}"


def encode(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def add(target, name, data, mode=0o644):
    entry = tarfile.TarInfo(name)
    entry.mode = mode
    entry.size = len(data)
    target.addfile(entry, io.BytesIO(data))


def blob(target, kind, data):
    checksum = digest(data)
    add(target, "blobs/" + checksum.replace(":", "/"), data)
    return {"mediaType": media + kind, "digest": checksum, "size": len(data)}


def image(target, arch, machine):
    binary = (dist / ("metrics-scraper-linux-" + arch)).read_bytes()
    if binary[:6] != b"\x7fELF\x02\x01" or struct.unpack_from("<H", binary, 18)[0] != machine:
        raise ValueError("ELF architecture mismatch")
    offset = struct.unpack_from("<Q", binary, 32)[0]
    size, count = struct.unpack_from("<HH", binary, 54)
    for idx in range(count):
        if struct.unpack_from("<I", binary, offset + idx * size)[0] == 3:
            raise ValueError("dynamic loader not allowed in scratch image")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as layer:
        for directory in ("tmp", "data"):
            info = tarfile.TarInfo(directory)
            info.type = tarfile.DIRTYPE
            info.mode = 0o750
            info.uid = info.gid = 10001
            layer.addfile(info)
        add(layer, "metrics-sidecar", binary, 0o755)
    plain = buffer.getvalue()
    layer = blob(target, "layer.v1.tar+gzip", gzip.compress(plain, compresslevel=5, mtime=0))
    platform = {"architecture": arch, "os": "linux"}
    config = blob(target, "config.v1+json", encode({
        **platform, "rootfs": {"type": "layers", "diff_ids": [digest(plain)]},
        "config": {"User": "10001:10001", "Entrypoint": ["/metrics-sidecar"],
                   "ExposedPorts": {"8000/tcp": {}}}}))
    manifest = blob(target, "manifest.v1+json", encode({
        "schemaVersion": 2, "mediaType": media + "manifest.v1+json",
        "config": config, "layers": [layer]}))
    return {**manifest, "platform": platform}


with tarfile.open(archive, "w") as output:
    add(output, "oci-layout", encode({"imageLayoutVersion": "1.0.0"}))
    children = [image(output, "amd64", 62), image(output, "arm64", 183)]
    index = blob(output, "index.v1+json", encode({
        "schemaVersion": 2, "mediaType": media + "index.v1+json", "manifests": children}))
    index["annotations"] = {"org.opencontainers.image.ref.name": tag, "io.containerd.image.name": "docker.io/library/" + tag}
    add(output, "index.json", encode({"schemaVersion": 2, "manifests": [index]}))

with tarfile.open(archive) as checked:
    def read(desc):
        data = checked.extractfile("blobs/" + desc["digest"].replace(":", "/")).read()
        if digest(data) != desc["digest"] or len(data) != desc["size"]:
            raise ValueError("invalid content descriptor")
        return data

    top = json.load(checked.extractfile("index.json"))
    for child in json.loads(read(top["manifests"][0]))["manifests"]:
        manifest = json.loads(read(child))
        config = json.loads(read(manifest["config"]))
        layer = gzip.decompress(read(manifest["layers"][0]))
        if digest(layer) != config["rootfs"]["diff_ids"][0]:
            raise ValueError("layer mismatch")
        with tarfile.open(fileobj=io.BytesIO(layer)) as contents:
            expected = dist / ("metrics-scraper-linux-" + config["architecture"])
            if contents.extractfile("metrics-sidecar").read() != expected.read_bytes():
                raise ValueError("entrypoint mismatch")
        print("Verified", config["architecture"], child["digest"])
