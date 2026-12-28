"""Stage a pinned compact proof in explicit Kubernetes contexts. Offline unless --send."""
import argparse
import base64
from pathlib import Path
import re
import subprocess

from order_archive import canonical, decode, require
from order_proof import read_pinned, reorder


def validate(source, pin, publication, archive):
    raw = read_pinned(source, pin)
    require(len(raw) <= 1024 * 1024, "oversized proof")
    proof = decode(raw)
    require(set(proof) == {"version", "archive", "publication", "field", "groups", "orders"}
            and type(proof["version"]) is int and proof["version"] == 1, "unexpected format")
    require(publication and publication == proof["publication"] and proof["archive"] == archive
            and re.fullmatch("[0-9a-f]{64}", archive), "wrong publication")
    require(type(proof["field"]) is str and proof["field"], "missing position key")
    groups = proof["groups"]
    require(type(groups) is list and groups and type(proof["orders"]) is dict, "bad groups")
    reorder(groups, groups)
    for idx, order in proof["orders"].items():
        require(re.fullmatch("0|[1-9][0-9]*", idx) and int(idx) < len(groups)
                and type(order) is list and 2 <= len(order) <= 64, "invalid tie")
        reorder(order, order)
    require(canonical(proof) + b"\n" == raw, "noncanonical proof")
    return base64.b64encode(raw).decode("ascii")


def stage(context, namespace, name, payload):
    resource = f"/api/v1/namespaces/{namespace}/secrets"
    command = ["kubectl", "--context", context, "--request-timeout=20s"]
    secret = dict(apiVersion="v1", kind="Secret", immutable=True, type="Opaque",
                  metadata=dict(name=name, namespace=namespace), data={"order.proof": payload})
    # Never patch an existing object. A lost reply or retry may mean it already exists.
    try:
        subprocess.run(command + ["create", "--raw", resource, "-f", "-"], input=canonical(secret),
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, check=False)
    except subprocess.TimeoutExpired:
        pass
    response = subprocess.run(command + ["get", "--raw", resource + "/" + name],
                              capture_output=True, timeout=30, check=True)
    actual = decode(response.stdout)
    metadata = actual["metadata"]
    require(metadata["name"] == name and metadata["namespace"] == namespace
            and not metadata.get("deletionTimestamp") and actual["immutable"] is True
            and actual["type"] == "Opaque" and actual["data"] == secret["data"], "unexpected object")


def distribute(source, pin, publication, archive, targets, send=False):
    payload = validate(source, pin, publication, archive)
    require(targets and len(set(targets)) == len(targets), "missing or repeated target")
    parsed = []
    for target in targets:
        context, namespace = target.rsplit("/", 1)
        require(context and not context.startswith("-") and context.isprintable()
                and len(namespace) <= 63 and re.fullmatch("[a-z0-9]([-a-z0-9]*[a-z0-9])?", namespace),
                "invalid target")
        parsed.append((context, namespace))
    name = "writer-order-" + pin[:48]
    for context, namespace in parsed:
        if send:
            stage(context, namespace, name, payload)
        print("verified" if send else "planned", context, namespace, name, flush=True)
    return name


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("proof", type=Path)
    parser.add_argument("--proof-sha256", required=True)
    parser.add_argument("--archive-sha256", required=True)
    parser.add_argument("--publication", required=True)
    parser.add_argument("--target", action="append", required=True, metavar="CONTEXT/NAMESPACE")
    parser.add_argument("--send", action="store_true", help="create and read back immutable proof Secrets")
    args = parser.parse_args()
    try:
        distribute(args.proof, args.proof_sha256, args.publication, args.archive_sha256, args.target, args.send)
    except (ValueError, KeyError, TypeError, OSError, AttributeError, RecursionError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"proof distribution failed ({type(exc).__name__}). Do not roll out. Check targets and retry.\n")
