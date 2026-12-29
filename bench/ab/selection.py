#!/usr/bin/env python3
"""Pick the A/B shapes a change needs, from the files it touches.

The mapping is not maintained by hand: every shape in shapes.json declares the
conformance registry items it measures (`covers`), and the registry items name
the code that implements them (implementation sites, `where`, `seen_in`, the
handler of an endpoint in registry/generated/proxy/implementation.json). A
changed source file selects every shape whose covered items point at it. So a
new registry item, a moved implementation or a new shape changes the selection
with no edit here, and `--check` (run by the conformance gate) fails when a
shape cannot be reached from any code.

Rules, per changed path:
  internal/, pkg/ (non-test Go)  shapes whose items name the file, plus the
                                 control smoke subset
  cmd/, go.mod, go.sum           the whole control set (flags, wiring and
                                 the module graph reach every query)
  bench/ab/shapes.json           in a product PR: added or edited shapes, plus smoke
  A/B harness, stack and data    in a product PR: control smoke subset
  everything else                nothing: docs, CI, Helm chart, Dockerfile,
                                 tests, registry text and website do not
                                 change the host-built binary

Endpoint items (loki_api_v1_*) sit under every shape of an endpoint and their
handler file is touched by most changes, so a handler change selects that
endpoint's smoke shapes, not every shape behind the endpoint.

Ranges. A pull request run measures its shapes at 1h; a required runtime proof
measures each shape at its declared ranges up to 48h (runtime_cells). A shape
that declares its own "ranges" in shapes.json is measured at them whenever a pull
request selects it (range_cells, the selection's "cells"): a row locked at a
range the 1h cell cannot show, such as the label browser's 24h rows, is then
judged on the pull request that could move it. Its other shapes stay at 1h.

  selection.py --base origin/main              files from git diff base...HEAD
  selection.py --files internal/proxy/x.go ... explicit file list
  selection.py --check                         gate: every shape is reachable
  selection.py --all                           the baseline run: every shape of every set

Prints JSON: {"run": bool, "sets": {set: [shape, ...]}, "why": {...}, ...}.
"""
import argparse
import glob
import json
import math
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, ROOT)
from scripts.ci.change_scope import product_evidence  # noqa: E402
SHAPES = "bench/ab/shapes.json"
REGISTRY = "conformance/registry"
IMPLEMENTATION = f"{REGISTRY}/generated/proxy/implementation.json"
CONTROL = "control"
GENERIC = re.compile(r"^(loki_api_v1_|api_prom_)")
SOURCE = re.compile(r"\b((?:internal|pkg|cmd)/[A-Za-z0-9_./-]+?\.go)\b")
# Registry keys whose values name other items this item stands on.
LINK_KEYS = ("proves", "cases", "covers", "endpoints", "behaviours", "translations", "logql")
LINK_BLOCK = re.compile(r"^(\s*)(" + "|".join(LINK_KEYS) + r"):[ \t]*(.*)$")
TOKEN = re.compile(r"[A-Za-z0-9_./:-]+")

# The A/B builds are host `go build`s, so the Dockerfile is not what they
# measure; the toolchain and module graph are.
RUNTIME_ALL = ("go.mod", "go.sum")
# These paths contribute controls when the PR also changes the product.
HARNESS = (
    "bench/ab/answers.py", "bench/ab/perf_matrix.py", "bench/ab/report.py", "bench/ab/stack.py", "bench/ab/selection.py",
    "bench/ab/pr_smoke.py", "bench/ab/comment.py", "bench/ab/docker-compose.ab.yml",
    "bench/ab/docker-compose.ab-loki-defaults.yml",
    "test/e2e-compat/docker-compose.yml", "test/e2e-compat/loki-local-config.yaml",
    "test/e2e-compat/log-generator.py", ".github/workflows/perf-ab.yaml",
)
# The gate's Go decision core and its process, and the summary's Go port (perfreport): a change to any is a harness
# change (their tests included).
HARNESS_PREFIXES = ("bench/ab/gate/", "bench/cmd/gate2x/", "test/perf/report/", "test/perf/cmd/perfreport/")

RUNTIME_PROOF_PREFIXES = ("internal/logql/", "internal/logsql/", "internal/queryplan/", "internal/translate/")
RUNTIME_PROOF_FILES = {"internal/proxy/query_translation.go", "internal/proxy/query_lowering.go",
                       "internal/proxy/query_plan.go", "internal/translator/ast_translate.go"}


def runtime_proof_path(path):
    return classify(path) == "code" and (path.startswith(RUNTIME_PROOF_PREFIXES) or path in RUNTIME_PROOF_FILES)


def runtime_proof_problems(result):
    proof = result.get("runtime_proof", {})
    if not proof.get("required"):
        return []
    return [f"AST/planner runtime proof: {path} has no registry-linked targeted API shape; controls alone are insufficient"
            for path in proof.get("unmapped", [])]


def query_lookback(query):
    """History read before the request start by the catalog's range selectors and offsets."""
    units = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}
    duration = r"(?:[0-9]+(?:ms|[smhdwy]))+"
    def longest(pattern):
        return max((sum(int(n) * units[u] for n, u in re.findall(r"([0-9]+)(ms|[smhdwy])", d))
                    for d in re.findall(pattern, query)), default=0)
    return math.ceil(longest(r"\[(" + duration + r")\]") + longest(r"\boffset\s+(" + duration + ")"))


def runtime_cells(sets, spec):
    """The selected shapes' declared cells, never a cross-product of unrelated ranges."""
    cells = {}
    for name, names in sets.items():
        group = spec["sets"][name]
        for shape in group["shapes"]:
            if shape["name"] not in names:
                continue
            ranges = ["instant"] if shape.get("instant") else [
                r for r in shape.get("ranges", group.get("ranges", ["1h"]))
                if r in spec["ranges"] and spec["ranges"][r][0] <= 48 * 3600]
            cells[f"{name}/{shape['name']}"] = ranges or ["1h"]
    return cells


def range_cells(sets, spec):
    """{set/shape: ranges} for the selected shapes that declare their own "ranges" (up to 48h), for a run without
    a required runtime proof: those shapes are measured at them, every other shape at the run's ranges (1h)."""
    cells = {}
    for name, names in sets.items():
        for shape in spec["sets"][name]["shapes"]:
            if shape["name"] in names and shape.get("ranges") and not shape.get("instant"):
                ranges = [r for r in shape["ranges"] if r in spec["ranges"] and spec["ranges"][r][0] <= 48 * 3600]
                if ranges:
                    cells[f"{name}/{shape['name']}"] = ranges
    return cells


def cells_of(sel):
    """The per-shape ranges a selection plans: the runtime proof's cells when one is required, else its range_cells
    (shapes with none run at the run's ranges)."""
    proof = sel.get("runtime_proof", {})
    return proof.get("cells", {}) if proof.get("required") else sel.get("cells", {})


def read(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return f.read()


def read_at(ref, path, root=None):
    """Read a repository file at its own revision; only an absent file is optional."""
    listed = subprocess.run(["git", "ls-tree", "--name-only", ref, "--", path], cwd=root or ROOT,
                            capture_output=True, text=True, check=True).stdout
    if not listed.strip():
        return None
    return subprocess.run(["git", "show", f"{ref}:{path}"], cwd=root or ROOT,
                          capture_output=True, text=True, check=True).stdout


def resolve_case_queries(entries, root=None, ref=None):
    """Use the existing typed quality case as the sole query definition."""
    referenced = [e for e in entries if e.get("case_id")]
    if not referenced:
        return
    matrix_path = "test/e2e-compat/query-semantics-matrix.json"
    if ref:
        text = read_at(ref, matrix_path, root=root) if root is not None else read_at(ref, matrix_path)
        if text is None:
            raise ValueError(f"{ref}: referenced typed matrix is missing")
        matrix = json.loads(text)
    else:
        with open(os.path.join(root or ROOT, matrix_path), encoding="utf-8") as handle:
            matrix = json.load(handle)
    cases = {c["id"]: c for c in matrix["cases"]}
    for entry in referenced:
        case = cases.get(entry["case_id"])
        if not case or case.get("endpoint") != "query_range" or case.get("expectation") != "success":
            raise ValueError(f"{entry['case_id']}: runtime scene needs a successful query_range matrix case")
        if "query" in entry:
            raise ValueError(f"{entry['case_id']}: query must come only from the typed matrix")
        entry["query"] = case["query"]


def load_shapes(text=None, ref=None):
    spec = json.loads(text if text is not None else read(SHAPES))
    resolve_case_queries([shape for group in spec["sets"].values() for shape in group["shapes"]], ref=ref)
    return spec


def registry_items():
    """id -> (source files named by the item, ids the item links to)."""
    items = {}
    for path in glob.glob(os.path.join(ROOT, REGISTRY, "**", "*.yaml"), recursive=True):
        rel = os.path.relpath(path, ROOT)
        if any(f"/{d}/" in rel for d in ("generated", "state", "schema")):
            continue
        text = read(rel)
        m = re.search(r"^id:\s*(\S+)", text, re.M)
        if not m:
            continue
        # Registry prose also cites upstream sources (Loki's pkg/...); only
        # files of this repository select anything.
        files = {f for f in SOURCE.findall(text) if os.path.exists(os.path.join(ROOT, f))}
        items[m.group(1).strip("'\"")] = (files, link_tokens(text))
    if os.path.exists(os.path.join(ROOT, IMPLEMENTATION)):
        for entry in json.loads(read(IMPLEMENTATION))["endpoints"]:
            files = {w.split(":")[0] for w in entry.get("where") or []}
            if entry["id"] in items:
                items[entry["id"]][0].update(files)
            else:
                items[entry["id"]] = (files, set())
    return items


def link_tokens(text):
    """Identifiers listed under the link keys, inline ([a, b]) or as a block (- a)."""
    out, indent = set(), None
    for line in text.splitlines():
        m = LINK_BLOCK.match(line)
        if m:
            indent = len(m.group(1))
            out.update(TOKEN.findall(m.group(3).split("#")[0]))
            continue
        if indent is None:
            continue
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if len(line) - len(line.lstrip()) <= indent and not stripped.startswith("-"):
            indent = None
            continue
        out.update(TOKEN.findall(stripped.lstrip("-").split("#")[0]))
    return out


def shape_files(shape, items):
    """Source files behind a shape: its covered items, and the items those link to (one hop)."""
    files, generic = set(), set()
    for item in shape.get("covers") or []:
        if GENERIC.match(item):
            generic.update(items.get(item, (set(), set()))[0])
            continue
        own, links = items.get(item, (set(), set()))
        files |= own
        for linked in links:
            if linked in items and not GENERIC.match(linked):
                files |= items[linked][0]
    return files, generic


def shapes_at(ref):
    """Resolve the catalog and referenced matrix at the same immutable revision."""
    text = read_at(ref, SHAPES)
    return {} if text is None else load_shapes(text, ref=ref)["sets"]


def changed_shapes(base, head=None):
    """(set, shape) pairs shapes.json adds or edits between base and head (default: the working tree)."""
    before = {(s, sh["name"]): sh for s, v in shapes_at(base).items() for sh in v["shapes"]}
    after = shapes_at(head) if head else load_shapes()["sets"]
    return [(s, sh["name"]) for s, v in after.items() for sh in v["shapes"] if before.get((s, sh["name"])) != sh]


def classify(path):
    if (path in HARNESS or path.startswith(HARNESS_PREFIXES)
            or path.startswith("bench/ab/") and path.endswith(".py") and "/tests/" not in path):
        return "harness"
    if path == SHAPES:
        return "shapes"
    if path.endswith("_test.go"):
        return "ignored"
    if path.startswith("cmd/") and path.endswith(".go") or path in RUNTIME_ALL:
        return "runtime"
    if path.startswith(("internal/", "pkg/")) and path.endswith(".go"):
        return "code"
    return "ignored"


def select(files, base=None, spec=None, items=None, head=None):
    spec = spec or load_shapes()
    items = items if items is not None else registry_items()
    chosen = {}  # (set, shape) -> reasons

    def add(set_name, shape_name, why):
        chosen.setdefault((set_name, shape_name), [])
        if why not in chosen[(set_name, shape_name)]:
            chosen[(set_name, shape_name)].append(why)

    kinds = {f: classify(f) for f in files}
    targeted = {f: [] for f in files if runtime_proof_path(f)}
    relevant = [f for f, k in kinds.items() if k != "ignored"]
    evidence = product_evidence(files)
    if not evidence:
        return {"run": False, "changed": len(files), "relevant": [], "ignored": list(files),
                "sets": {}, "why": {}}
    control = spec["sets"].get(CONTROL, {"shapes": []})["shapes"]
    smoke = [s for s in control if s.get("smoke")]
    code = {f for f, k in kinds.items() if k == "code"}
    for set_name, shape_set in spec["sets"].items():
        for shape in shape_set["shapes"]:
            specific, generic = shape_files(shape, items)
            for f in sorted(code & specific):
                add(set_name, shape["name"], f)
                if f in targeted:
                    targeted[f].append(f"{set_name}/{shape['name']}")
            if set_name == CONTROL and shape.get("smoke"):
                for f in sorted(code & generic):
                    add(set_name, shape["name"], f"{f} (endpoint handler)")
    for f, kind in kinds.items():
        if kind == "runtime":
            for shape in control:
                add(CONTROL, shape["name"], f)
        elif kind == "shapes" and base:
            for set_name, shape_name in changed_shapes(base, head):
                add(set_name, shape_name, "shape added or edited")
    if evidence:
        for shape in smoke:
            add(CONTROL, shape["name"], "control smoke")
    sets = {}
    for set_name, shape_set in spec["sets"].items():
        names = [s["name"] for s in shape_set["shapes"] if (set_name, s["name"]) in chosen]
        if names:
            sets[set_name] = names
    result = {
        "run": bool(sets),
        "changed": len(files),
        "relevant": relevant,
        "ignored": [f for f, k in kinds.items() if k == "ignored"],
        "sets": sets,
        "why": {f"{s}/{n}": r for (s, n), r in chosen.items()},
    }
    if targeted:
        cells = runtime_cells(sets, spec)
        measured = {r for ranges in cells.values() for r in ranges if r != "instant"}
        result["runtime_proof"] = {
            "required": True, "targeted": targeted,
            "unmapped": [f for f, shapes in targeted.items() if not shapes],
            "ranges": sorted(measured, key=lambda r: (spec["ranges"][r][0], r)) or ["1h"],
            "cells": cells,
        }
    else:
        cells = range_cells(sets, spec)
        if cells:
            result["cells"] = cells
    return result


BASELINE_WHY = "baseline run: every shape of every set"


def select_all(spec=None, files=(), items=None):
    """The baseline run's selection: every shape of every set, in shapes.json order.

    Same shape as select(): the run is never empty, so the job measures and
    comments instead of ending as 'nothing to run'.
    """
    spec = spec or load_shapes()
    sets = {name: [s["name"] for s in v["shapes"]] for name, v in spec["sets"].items() if v["shapes"]}
    result = {
        "run": bool(sets),
        "baseline": True,
        "changed": 0,
        "relevant": [],
        "ignored": [],
        "sets": sets,
        "why": {f"{name}/{shape}": [BASELINE_WHY] for name, shapes in sets.items() for shape in shapes},
    }
    if files:
        targeted = select(files, spec=spec, items=items)
        if "runtime_proof" in targeted:
            result["runtime_proof"] = targeted["runtime_proof"]
            result["runtime_proof"]["cells"] = runtime_cells(sets, spec)
            measured = {r for ranges in result["runtime_proof"]["cells"].values() for r in ranges if r != "instant"}
            result["runtime_proof"]["ranges"] = sorted(measured, key=lambda r: (spec["ranges"][r][0], r)) or ["1h"]
    return result


def check(spec=None, items=None):
    spec = spec or load_shapes()
    items = items if items is not None else registry_items()
    problems = []
    control = spec["sets"].get(CONTROL)
    if not control or not any(s.get("smoke") for s in control["shapes"]):
        problems.append(f"{SHAPES}: the '{CONTROL}' set must mark at least one shape \"smoke\": true")
    for set_name, shape_set in spec["sets"].items():
        for shape in shape_set["shapes"]:
            if shape.get("smoke") and set_name != CONTROL:
                problems.append(f"{SHAPES}: {set_name}/{shape['name']} is marked smoke outside '{CONTROL}'")
            own = shape.get("ranges")
            if own is not None and (not isinstance(own, list) or not own or shape.get("instant") or any(
                    r not in shape_set.get("ranges", []) or spec["ranges"].get(r, [0])[0] > 48 * 3600 for r in own)):
                problems.append(f"{SHAPES}: {set_name}/{shape['name']} ranges must be a non-empty list of its set's "
                                "ranges up to 48h, on a shape that is not instant (range_cells)")
            specific, _ = shape_files(shape, items)
            if set_name != CONTROL and not specific:
                problems.append(f"{SHAPES}: {set_name}/{shape['name']} covers no registry item that names code, "
                                "so no change can select it; cover the behaviour, translation or case it measures")
    return problems


def changed_files(base, head="HEAD"):
    out = subprocess.run(["git", "diff", "--name-only", f"{base}...{head}"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout
    return [line for line in out.splitlines() if line]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default="", help="git ref; the change is base...HEAD")
    ap.add_argument("--head", default="HEAD")
    ap.add_argument("--files", nargs="*", help="explicit changed files (instead of git diff)")
    ap.add_argument("--check", action="store_true", help="gate: every shape is reachable from code")
    ap.add_argument("--all", action="store_true", help="the baseline run: select every shape of every set")
    ap.add_argument("--out", default="", help="also write the JSON here")
    ap.add_argument("--root", default="", help="repository checkout to read shapes and registry from (default: this one)")
    args = ap.parse_args()
    if args.root:
        global ROOT
        ROOT = os.path.abspath(args.root)
    if args.check:
        problems = check()
        for p in problems:
            print(p)
        print(f"bench/ab selection: {'FAILED' if problems else 'ok'} ({len(problems)} problem(s))")
        return 1 if problems else 0
    if args.all:
        files = args.files if args.files is not None else changed_files(args.base, args.head) if args.base else []
        result = select_all(files=files)
        text = json.dumps(result, indent=1)
        if args.out:
            with open(args.out, "w") as f:
                f.write(text + "\n")
        print(text)
        problems = runtime_proof_problems(result)
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1 if problems else 0
    base = args.base or "origin/main"
    files = args.files if args.files is not None else changed_files(base, args.head)
    result = select(files, base=base, head=None if args.head == "HEAD" else args.head)
    text = json.dumps(result, indent=1)
    if args.out:
        with open(args.out, "w") as f:
            f.write(text + "\n")
    print(text)
    problems = runtime_proof_problems(result)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
