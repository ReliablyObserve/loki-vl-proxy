import hashlib
import json
from pathlib import Path
import random
import tempfile
import unittest

from order_archive import canonical
from order_proof import compact_partial, restore, restore_partial, seal


class OrderProofTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.archive, self.export, self.proof, self.output = [root / n for n in ("archive", "export", "proof", "out")]
        self.groups = []
        for i, ranks in enumerate(([2**53, 2**53 + 1], [1, 1, None], [None], [0, "18446744073709551615"])):
            entries = [dict(line=json.dumps(dict(ms=100-j, seq=v)), metadata={"k": "Łódź"}) for j, v in enumerate(ranks)]
            self.groups.append(dict(timestamp=str(1700000000000000003-i), stream={"Pod": str(i)}, tenant="a", entries=entries))
        self.pin = self.make_proof()

    def make_proof(self):
        data = b"".join(canonical(g) + b"\n" for g in self.groups)
        self.archive.write_bytes(data)
        return seal(self.archive, hashlib.sha256(data).hexdigest(), "generation-7", "seq", self.proof)

    def replay(self, publication="generation-7"):
        self.export.write_bytes(b"".join(canonical(g) + b"\n" for g in self.groups))
        return restore(self.export, self.pin, publication, self.proof, self.output)

    def test_exact_reconstruction(self):
        self.assertEqual(list(json.loads(self.proof.read_bytes())["orders"]), ["1"])
        for i in range(20):
            rng = random.Random(i)
            rng.shuffle(self.groups)
            for g in self.groups:
                rng.shuffle(g["entries"])
            self.output = self.output.with_name(str(i))
            self.assertEqual(self.replay(), hashlib.sha256(self.archive.read_bytes()).hexdigest())
            self.assertEqual(self.output.read_bytes(), self.archive.read_bytes())
        with self.assertRaises(FileExistsError):
            self.replay()

    def test_refuse_mutations_before_publish(self):
        for mutation in ("duplicate", "missing", "replacement", "metadata", "tenant", "timestamp",
                         "stream", "position", "missing group", "duplicate group"):
            with self.subTest(mutation=mutation):
                self.groups = list(map(json.loads, self.archive.read_bytes().splitlines()))
                g = self.groups[1]
                entries = g["entries"]
                if mutation == "duplicate":
                    entries.append(entries[0])
                elif mutation == "missing":
                    entries.pop()
                elif mutation == "replacement":
                    entries[0]["line"] += " "
                elif mutation == "metadata":
                    entries[0]["metadata"]["k"] = "別"
                elif mutation == "position":
                    self.groups[0]["entries"][1]["line"] = '{"ms":99}'
                elif mutation == "missing group":
                    self.groups.pop()
                elif mutation == "duplicate group":
                    self.groups.append(g)
                elif mutation == "stream":
                    g["stream"] = {"pod": "1"}
                else:
                    g[mutation] = "999"
                with self.assertRaises(ValueError):
                    self.replay()
                self.assertFalse(self.output.exists())

    def test_swapped_proof_and_scope(self):
        with self.assertRaises(ValueError):
            self.replay("generation-8")
        self.proof = self.proof.with_name("swapped")
        self.groups[1]["entries"].reverse()
        self.assertNotEqual(self.make_proof(), self.pin)
        with self.assertRaises(ValueError):
            self.replay()
        self.assertFalse(self.output.exists())

    def test_partial_sender_recovery(self):
        partial = self.archive.with_name("partial")
        evidence = dict(publication="p", field="seq", groups=[self.groups[1]])
        ordered = sorted(self.groups, key=lambda g: canonical([g["tenant"], g["timestamp"], g["stream"]]))
        expected = b"".join(canonical(g)+b"\n" for g in ordered)
        pin = hashlib.sha256(expected).hexdigest()
        self.export.write_bytes(b"".join(canonical(g | {"entries": g["entries"][::-1]})+b"\n"
                                         for g in self.groups))
        def recover(doc, digest=pin):
            partial.write_bytes(canonical(doc))
            return restore_partial(self.export, digest, "p", partial, self.output)

        group = self.groups[1]
        for override in ({"publication": "q"}, {"field": "ms"}, {"groups": []},
                         {"groups": [group, group]}, {"groups": [group, self.groups[0]]},
                         {"groups": [group | {"entries": group["entries"][::-1]}]},
                         {"groups": [group | {"entries": group["entries"][:-1]}]},
                         {"groups": [group | {"tenant": "b"}]}):
            with self.subTest(keys=list(override)), self.assertRaises(ValueError):
                recover(evidence | override)
            self.assertFalse(self.output.exists())
        with self.assertRaises(ValueError):
            recover(evidence, "0"*64)
        self.assertFalse(self.output.exists())
        self.assertEqual(recover(evidence), pin)
        self.assertEqual(self.output.read_bytes(), expected)

    def test_compact_retained_groups_without_storing_messages(self):
        partial = self.archive.with_name("partial")
        partial.write_bytes(canonical(dict(publication="p", field="seq", groups=[self.groups[1]])))
        ordered = sorted(self.groups, key=lambda g: canonical([g["tenant"], g["timestamp"], g["stream"]]))
        expected = b"".join(canonical(g)+b"\n" for g in ordered)
        pin = hashlib.sha256(expected).hexdigest()
        self.export.write_bytes(b"".join(canonical(g | {"entries": g["entries"][::-1]})+b"\n"
                                         for g in self.groups))
        proof = self.archive.with_name("compact")
        for digest, publication in (("0"*64, "p"), (pin, "different")):
            with self.assertRaises(ValueError):
                compact_partial(self.export, digest, publication, partial, proof)
            self.assertFalse(proof.exists())
        token = compact_partial(self.export, pin, "p", partial, proof)
        self.assertEqual(set(json.loads(proof.read_bytes())), {"version", "archive", "field", "groups",
                                                               "publication", "orders"})
        self.assertNotIn(b"metadata", proof.read_bytes())
        partial.unlink()
        self.export.write_bytes(b"".join(reversed(self.export.read_bytes().splitlines(True))))
        self.assertEqual(restore(self.export, token, "p", proof, self.output), pin)
        self.assertEqual(self.output.read_bytes(), expected)

    def test_init_retry_checks_both_files(self):
        pin = self.replay()

        def retry():
            return restore(self.export, self.pin, "generation-7", self.proof, self.output, reuse_verified=True)

        self.assertEqual(retry(), pin)
        original = self.export.read_bytes()
        self.export.write_bytes(b"{}")
        with self.assertRaises((ValueError, KeyError)):
            retry()
        self.export.write_bytes(original)
        self.output.write_bytes(b"wrong")
        with self.assertRaises(ValueError):
            retry()
        self.assertEqual(self.output.read_bytes(), b"wrong")

    def test_conflicting_sequence(self):
        self.groups[0]["entries"].reverse()
        self.proof = self.proof.with_name("conflict")
        with self.assertRaises(ValueError):
            self.make_proof()
        self.assertFalse(self.proof.exists())
