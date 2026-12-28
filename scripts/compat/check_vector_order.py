"""Exercise the shipped Vector file reader with real checkpoints and a rotated file."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import time

from order_archive import build

# Vector 0.49.0-debian, linux/amd64 and linux/arm64.
IMAGE = "timberio/vector@sha256:6a56f8ee78e014d53a32fd7c6f6be9c18244fe861d938932fad8d6e65d3f5926"
CONFIG = Path(__file__).resolve().parents[2] / "examples/vector/order.yaml"
EXPORT = "/var/lib/vector/order-events.ndjson"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=60).strip()


def generation(root, index):
    name = f"{index}.jsonl"
    messages = ["identical first line", f"generation {index}"]
    data = b"".join((json.dumps(dict(_time="2026-01-02T03:04:05.000000001Z", app="test",
                                     _msg=message, level="info"))+"\n").encode() for message in messages)
    path = root / name
    path.write_bytes(data)
    spec = dict(sequence=0, format="auto", path="/sealed/"+name, events="events",
                sha256=hashlib.sha256(data).hexdigest(), writer_order_confirmed=True)
    manifest = root / f"manifest-{index}"
    manifest.write_text(json.dumps(dict(tenant="", publication=name, stream_fields=["app"],
                                        generations=[spec], generation_count=1)))
    return path, manifest, messages


def snapshot(container, root, count):
    for _ in range(30):
        time.sleep(1)
        if docker("exec", container, "sh", "-c",
                  f"test -f {EXPORT} && wc -l < {EXPORT} || echo 0") == str(count):
            break
    docker("stop", container)
    docker("cp", container+":"+EXPORT, str(root / "events"))
    if len((root / "events").read_bytes().splitlines()) != count:
        raise RuntimeError("missing or replayed collector records")


def run(root, container):
    docker("cp", str(CONFIG), container+":/tmp/order.yaml")
    sealed = root / "sealed"
    sealed.mkdir()
    files = [generation(root, i) for i in range(3)]
    for path, _, _ in files[:2]:
        path.rename(sealed / path.name)
    docker("cp", str(sealed), container+":/")
    docker("start", container)
    snapshot(container, root, 4)
    for _, manifest, _ in files[:2]:
        build(manifest, None)
    docker("cp", str(files[2][0]), container+":/sealed/")
    docker("start", container)
    snapshot(container, root, 6)
    for path, manifest, messages in files:
        archive = root / (path.name+".archive")
        build(manifest, archive, expected=build(manifest, None))
        if [v["line"] for v in json.loads(archive.read_bytes())["entries"]] != messages:
            raise RuntimeError("unexpected writer order")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        cid = docker("create", "--network", "none", IMAGE, "--config", "/tmp/order.yaml")
        try:
            run(Path(tmp), cid)
        finally:
            docker("rm", "-fv", cid)
