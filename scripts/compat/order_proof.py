"""Keep a compact order proof for a canonical, independently sealed sender archive."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import re

from order_archive import MAX_BYTES, canonical, check_chunks, decode, publish, require


def read_bounded(path):
    with path.open("rb") as f:
        data = f.read(MAX_BYTES + 1)
    require(0 < len(data) <= MAX_BYTES, "invalid export size")
    return data


def read_pinned(path, pin):
    data = read_bounded(path)
    require(hashlib.sha256(data).hexdigest() == pin, "wrong publication")
    return data


def groups(lines, sealed=False):
    seen = set()
    for raw in lines:
        require(len(raw) < 65536, "oversized group")
        group = decode(raw)
        if sealed:
            require(raw == canonical(group) + b"\n", "use the canonical archive builder")
        entries = group["entries"]
        require(type(entries) is list and 0 < len(entries) <= 64, "invalid tie")
        require(len(set(map(canonical, entries))) == len(entries), "duplicate entry")
        key = canonical([group["tenant"], group["timestamp"], group["stream"]])
        require(key not in seen, "duplicate group")
        seen.add(key)
        yield key, group


def positions(entries, field):
    keys = []
    for entry in entries:
        try:
            value = decode(entry["line"].encode()).get(field)
        except (ValueError, AttributeError, RecursionError):
            return None
        if type(value) not in (str, int) or not re.fullmatch("[0-9]{1,20}", str(value)) or int(value) >= 2**64:
            return None
        keys.append(int(value))
    return keys if len(set(keys)) == len(keys) else None


def permutation(items, key):
    # Store only indices into the canonical ordering, never labels or messages.
    rank = {key(v): i for i, v in enumerate(sorted(items, key=key))}
    return [rank[key(v)] for v in items]


def seal(source, pin, publication, field, output):
    data = read_pinned(source, pin)
    require(publication and field and data.endswith(b"\n"), "missing proof scope")
    keys, orders = [], {}
    for key, group in groups(io.BytesIO(data), sealed=True):
        keys.append(key)
        entries = group["entries"]
        if len(entries) == 1:
            continue
        ranks = positions(entries, field)
        if ranks is None:
            orders[str(len(keys) - 1)] = permutation(entries, canonical)
        else:
            require(ranks == sorted(ranks), "writer sequence contradicts sender order")
    return write_proof(output, publication, field, pin, keys, orders)


def write_proof(output, publication, field, pin, keys, orders):
    proof = dict(version=1, publication=publication, field=field, archive=pin,
                 groups=permutation(keys, lambda k: k), orders=orders)
    return publish(output, [canonical(proof) + b"\n"])


def reorder(items, order):
    require(type(order) is list and len(order) == len(items) and all(type(i) is int for i in order)
            and sorted(order) == list(range(len(items))), "invalid permutation")
    return [items[i] for i in order]


def by_position(entries, ranks):
    require(ranks is not None, "missing writer sequence")
    return [entry for _, entry in sorted(zip(ranks, entries))]


def restore_partial(source, pin, publication, partial_path, output, *, compact=False):
    """Combine complete ambiguous ties with ranked groups, checking the full archive pin."""
    require(re.fullmatch("[0-9a-f]{64}", pin), "bad archive pin")
    proof = decode(read_bounded(partial_path))
    require(publication and publication == proof["publication"], "wrong scope")
    field = proof["field"]
    require(type(field) is str and field and type(proof["groups"]) is list, "bad partial proof")
    retained = dict(groups(canonical(g) for g in proof["groups"]))
    del proof
    batch = dict(groups(io.BytesIO(read_bounded(source))))

    keys = sorted(batch)
    orders = {}

    def ordered():
        for i, key in enumerate(keys):
            group = batch[key]
            entries = group["entries"]
            if len(entries) > 1:
                ranks = positions(entries, field)
                if ranks is None:
                    require(key in retained, "missing sender group")
                    saved = retained.pop(key)["entries"]
                    require(sorted(map(canonical, saved)) == sorted(map(canonical, entries)), "changed group")
                    if compact:
                        orders[str(i)] = permutation(saved, canonical)
                    group["entries"] = saved
                else:
                    group["entries"] = by_position(entries, ranks)
            yield canonical(group) + b"\n"
        require(not retained, "unexpected sender group")

    if compact:
        check_chunks(ordered(), pin)
        return write_proof(output, publication, field, pin, keys, orders)
    return publish(output, ordered(), expected=pin)


def compact_partial(source, pin, publication, partial_path, output):
    return restore_partial(source, pin, publication, partial_path, output, compact=True)


def restore(source, pin, publication, proof_path, output, *, reuse_verified=False):
    proof = decode(read_pinned(proof_path, pin))
    require(proof["version"] == 1 and publication and publication == proof["publication"], "wrong scope")
    batch = dict(groups(io.BytesIO(read_bounded(source))))
    keys = reorder(sorted(batch), proof["groups"])
    orders = proof["orders"]

    def ordered():
        for i, key in enumerate(keys):
            group = batch[key]
            entries = group["entries"]
            if str(i) in orders:
                group["entries"] = reorder(sorted(entries, key=canonical), orders.pop(str(i)))
            elif len(entries) > 1:
                ranks = positions(entries, proof["field"])
                group["entries"] = by_position(entries, ranks)
            yield canonical(group) + b"\n"
        require(not orders, "unexpected tie")

    require(re.fullmatch("[0-9a-f]{64}", proof["archive"]), "bad archive pin")
    if reuse_verified and output.exists():
        # A pod may rerun its init container with the previous emptyDir.
        # Neither the file nor the input export is trusted on retry.
        check_chunks(ordered(), proof["archive"])
        require(not output.is_symlink() and output.is_file(), "not a regular archive")
        read_pinned(output, proof["archive"])
        return proof["archive"]
    return publish(output, ordered(), expected=proof["archive"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--publication", required=True)
    parser.add_argument("--sha256", required=True, help="trusted archive digest, or proof digest for --restore-proof")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--seal-field")
    mode.add_argument("--restore-proof", type=Path)
    mode.add_argument("--restore-partial", type=Path, help="retained sender groups for a sorted publication")
    mode.add_argument("--compact-partial", type=Path, help="verify retained groups and emit only a compact proof")
    parser.add_argument("--reuse-verified", action="store_true", help="recheck existing output on init retry")
    args = parser.parse_args()
    if args.reuse_verified and args.restore_proof is None:
        parser.error("--reuse-verified requires --restore-proof")
    try:
        if args.compact_partial is not None:
            print(compact_partial(args.source, args.sha256, args.publication, args.compact_partial, args.output))
        elif args.restore_partial is not None:
            print(restore_partial(args.source, args.sha256, args.publication, args.restore_partial, args.output))
        elif args.restore_proof is None:
            print(seal(args.source, args.sha256, args.publication, args.seal_field, args.output))
        else:
            print(restore(args.source, args.sha256, args.publication, args.restore_proof, args.output,
                          reuse_verified=args.reuse_verified))
    except (ValueError, KeyError, TypeError, OSError, AttributeError, RecursionError) as exc:
        parser.exit(1, f"proof rejected ({type(exc).__name__})\n")
