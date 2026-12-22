#!/usr/bin/env python3
"""Inventory the VictoriaLogs LogsQL surface per release, and what the proxy uses.

VictoriaLogs implements one file per pipe and per stats function
(lib/logstorage/pipe_*.go, stats_*.go), so the tree of a release tag is an exact
inventory. This script walks the supported tags, records the first release each
pipe and stats function appeared in, checks whether the proxy emits it, and
seeds one registry file per construct under conformance/registry/vl/logsql/.

That gives the answer the registry needs for every LogQL construct: which
VictoriaLogs function can serve it, from which version, and whether the proxy
uses it natively today.

Usage: sync_vl_surface.py [--tags v1.44.0,v1.45.0,...]
       sync_vl_surface.py --offline conformance/registry/generated/vl/logsql-surface.json
         (recompute only what the proxy emits; the conformance gate checks it is current)

What the proxy emits is read from its Go sources by test/registry/cmd/vlsurface (one pass over the files;
the script's own scan took about eighteen seconds). This script keeps the network part: the release tag walk
and the registry files seeded per construct.
"""
import argparse, json, os, re, subprocess, sys
from registry_io import write_text

# Every minor release from v1.40.0 to the latest, so `since` is the release a
# construct first appeared in, not the next sampled one.
DEFAULT_TAGS = [f"v1.{minor}.0" for minor in range(40, 54)]
TREE = ("gh api 'repos/VictoriaMetrics/VictoriaLogs/git/trees/{tag}?recursive=1' "
        "-q '.tree[].path'")
FILE_RE = re.compile(r'^lib/logstorage/(pipe|stats)_([a-z_0-9]+)\.go$')
SKIP = {"pipe": {"utils"}, "stats": {"utils"}}


def tree(tag):
    result = subprocess.run(["/bin/sh", "-c", "env -u GITHUB_TOKEN " + TREE.format(tag=tag)],
                            capture_output=True, text=True)
    return [line for line in result.stdout.splitlines()]


def constructs(tag):
    found = {}
    for path in tree(tag):
        if "_test" in path:
            continue
        match = FILE_RE.match(path)
        if not match:
            continue
        kind, name = match.group(1), match.group(2)
        if name in SKIP.get(kind, ()):
            continue
        found[f"{kind}:{name}"] = path
    return found


def refresh_usage(path):
    """Recompute used_by_proxy and used_in of an existing inventory from the source tree, without the network
    (the release tags and `since` stay as the last full run wrote them). The scan is the Go command
    test/registry/cmd/vlsurface, run from the repository root; it prints the summary line."""
    done = subprocess.run(["go", "run", "./test/registry/cmd/vlsurface", "--offline", path], capture_output=True, text=True)
    if done.returncode:
        raise SystemExit((done.stderr or done.stdout).strip() or "vlsurface failed")
    print(done.stdout.strip())
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tags", default=",".join(DEFAULT_TAGS))
    parser.add_argument("--offline", metavar="PATH",
                        help="recompute only which constructs the proxy emits in the inventory at PATH (no network)")
    args = parser.parse_args()
    if args.offline:
        refresh_usage(args.offline)
        return 0
    tags = args.tags.split(",")
    first_seen, per_tag = {}, {}
    for tag in tags:
        found = constructs(tag)
        if not found:
            print(f"warning: no files listed for {tag}, skipping", file=sys.stderr)
            continue
        per_tag[tag] = sorted(found)
        for key in found:
            first_seen.setdefault(key, tag)
    entries = []
    for key, since in sorted(first_seen.items()):
        kind, name = key.split(":", 1)
        entries.append({"kind": kind, "name": name, "since": since,
                        "present_in_latest": key in set(per_tag[tags[-1]]),
                        "used_by_proxy": False, "used_in": []})
    os.makedirs("conformance/registry/generated/vl", exist_ok=True)
    surface = "conformance/registry/generated/vl/logsql-surface.json"
    with open(surface, "w") as handle:
        json.dump({"tags": tags, "constructs": entries}, handle, indent=2, sort_keys=True)
        handle.write("\n")
    # What the proxy emits is the Go scan's; it rewrites used_by_proxy and used_in in the file just written.
    entries = refresh_usage(surface)["constructs"]

    os.makedirs("conformance/registry/vl/logsql", exist_ok=True)
    written = 0
    for entry in entries:
        identifier = f"{entry['kind']}-{entry['name'].replace('_', '-')}"
        target = f"conformance/registry/vl/logsql/{identifier}.yaml"
        if os.path.exists(target):
            continue
        used_in = "\n".join(f"    - {path}" for path in entry["used_in"][:6]) or "    []"
        write_text(target,
            f"id: {identifier}\nkind: vl_{entry['kind']}\nname: {entry['name']}\n"
            f"since: {entry['since']}\n"
            f"generated:\n  used_by_proxy: {str(entry['used_by_proxy']).lower()}\n"
            f"  used_in:\n{used_in}\n\n"
            "what_it_does: |\n  TODO: what the construct computes in VictoriaLogs.\n"
            "serves_logql: []   # LogQL construct ids this can serve natively\n"
            "proxy_usage: |\n  TODO: native use, the transformation used instead, or why it is\n"
            "  not applicable to Loki semantics.\n"
            "fallback: |\n  TODO: what the proxy does on a backend older than `since`.\n"
            "cases: []\n")
        written += 1
    used = sum(1 for entry in entries if entry["used_by_proxy"])
    by_since = {}
    for entry in entries:
        by_since.setdefault(entry["since"], [0, 0])
        by_since[entry["since"]][0] += 1
        by_since[entry["since"]][1] += 1 if entry["used_by_proxy"] else 0
    print(f"VictoriaLogs LogsQL surface: {len(entries)} constructs across {len(per_tag)} releases, "
          f"{used} used by the proxy ({written} files written)")
    for tag in tags:
        if tag in by_since:
            total, hit = by_since[tag]
            print(f"  first seen in {tag}: {total:3} constructs, {hit} used by the proxy")
    return 0


if __name__ == "__main__":
    sys.exit(main())
