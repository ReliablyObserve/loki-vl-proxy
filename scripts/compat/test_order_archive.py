import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from order_archive import build


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.spec = dict(publication="sealed-A", tenant="team", stream_fields=["app"],
                         generation_count=2, generations=[])
        for seq in range(2):
            records, events = [], []
            offset = 0
            for line in ["żółć", "中"]:
                msg = json.dumps(dict(_time="2026-12-01T10:00:00.000000001Z",
                                      _msg=line+str(seq), app="demo", level="info"),
                                 ensure_ascii=False)
                records.append(msg)
                events.append(json.dumps(dict(file="app.log", position=offset, message=msg)))
                offset += len(msg.encode())+1
            blob = ("\n".join(records)+"\n").encode()
            (self.root / str(seq)).write_bytes(blob)
            (self.root / f"{seq}.events").write_text("\n".join([events[1], *events]))
            self.spec["generations"].append(dict(sequence=seq, path="app.log", format="vector",
                                                 source=str(seq), events=f"{seq}.events",
                                                 sha256=hashlib.sha256(blob).hexdigest()))

    def publish(self, target="archive"):
        manifest = self.root / "manifest"
        manifest.write_text(json.dumps(self.spec))
        return build(manifest, self.root / target)

    def test_rotation_duplicates_and_restart(self):
        digest = self.publish()
        self.assertEqual(self.publish("replay"), digest)
        with self.assertRaises(FileExistsError):
            self.publish()
        data = (self.root / "archive").read_bytes()
        self.assertEqual(hashlib.sha256(data).hexdigest(), digest)
        self.assertEqual([x["line"] for x in json.loads(data)["entries"]],
                         ["żółć0", "中0", "żółć1", "中1"])

    def test_sealed_writer_matches_offset_export(self):
        expected = self.publish()
        for generation in self.spec["generations"]:
            generation.update(format="sealed-writer", writer_order_confirmed=True, published_records=2)
            generation.pop("events")
        self.assertEqual(self.publish("sealed"), expected)
        original = self.spec["generations"][0]
        for override in ({"writer_order_confirmed": False}, {"published_records": 1},
                         {"published_records": True}, {"events": "0.events"},
                         {"sha256": "0" * 64}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                self.spec["generations"][0] = original | override
                self.publish("bad")

    def test_recover_rotated_files_from_collector_events(self):
        expected = self.publish()
        for gen in self.spec["generations"]:
            (self.root / gen.pop("source")).unlink()
            gen["writer_order_confirmed"] = True
        for kind in ("vector", "fluent-bit", "otel"):
            for gen in self.spec["generations"]:
                events = (self.root / f"{gen['sequence']}.events").read_text().splitlines()
                batch = list(map(json.loads, reversed(events)))
                if kind == "fluent-bit":
                    for record in batch:
                        record["log"] = record.pop("message")
                elif kind == "otel":
                    logs = [dict(body={"stringValue": r["message"]}, attributes=[
                        dict(key="log.file.path", value={"stringValue": r["file"]}),
                        dict(key="log.file.record_offset", value={"intValue": str(r["position"])}),
                    ]) for r in batch]
                    batch = [dict(resourceLogs=[dict(scopeLogs=[dict(logRecords=logs)])])]
                gen.update(format=kind, events=f"{gen['sequence']}.{kind}")
                (self.root / gen["events"]).write_text("\n".join(map(json.dumps, batch)))
            self.assertEqual(self.publish(kind), expected)
            for gen in self.spec["generations"]:
                gen["format"] = "auto"
            self.assertEqual(self.publish(kind+"-auto"), expected)

        attr = logs[0]["attributes"][1]["value"]
        for invalid in (False, float(attr["intValue"]), " 0"):
            attr["intValue"] = invalid
            (self.root / gen["events"]).write_text(json.dumps(batch[0]))
            with self.assertRaises(ValueError):
                self.publish()

    def test_recovery_requires_complete_independent_evidence(self):
        gen = self.spec["generations"][0]
        gen.pop("source")
        with self.assertRaises(ValueError):
            self.publish()
        gen["writer_order_confirmed"] = True
        path = self.root / gen["events"]
        lines = path.read_text().splitlines()
        for bad in (lines[:1], [lines[1]], lines + [lines[0].replace("demo", "oops")],
                    [lines[1].replace("demo", "oops"), lines[0]], []):
            path.write_text("\n".join(bad))
            with self.assertRaises(ValueError):
                self.publish()
            self.assertFalse((self.root / "archive").exists())
        path.write_text("\n".join(lines))
        gen["source"] = "missing"
        with self.assertRaises(FileNotFoundError):
            self.publish()

    def test_auto_export_selects_pinned_path(self):
        expected = self.publish()
        for gen in self.spec["generations"]:
            gen.pop("source")
            gen.update(format="auto", writer_order_confirmed=True)
            path = self.root / gen["events"]
            records = list(map(json.loads, path.read_text().splitlines()))
            records.append(dict(file="other.log", position=0, message="other"))
            path.write_text("\n".join(map(json.dumps, records)))
        self.assertEqual(self.publish("recovered"), expected)
        for override in ({"log": "ambiguous"}, {"resourceLogs": []}, {"file": "other.log"}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                path.write_text("\n".join(json.dumps(r | override) for r in records))
                self.publish("bad")
            self.assertFalse((self.root / "bad").exists())

    def test_auto_rejects_mixed_formats_and_missing_file(self):
        gen = self.spec["generations"][0]
        gen.pop("source")
        gen.update(format="auto", writer_order_confirmed=True)
        path = self.root / gen["events"]
        original = path.read_text()
        other = dict(file="other.log", position=0, log="other")
        for data in (json.dumps(other), original+"\n"+json.dumps(other)):
            path.write_text(data)
            with self.assertRaises(ValueError):
                self.publish()
            self.assertFalse((self.root / "archive").exists())

    def test_verify_without_writing_and_gate_publication(self):
        pin = self.publish()
        manifest = self.root / "manifest"
        before = set(self.root.iterdir())
        self.assertEqual(build(manifest, None), pin)
        for target in (None, self.root / "failed"):
            with self.assertRaises(ValueError):
                build(manifest, target, expected="0"*64)
        self.assertEqual(set(self.root.iterdir()), before)
        self.assertEqual(build(manifest, self.root / "verified", expected=pin), pin)
        self.assertEqual((self.root / "verified").read_bytes(), (self.root / "archive").read_bytes())

    def test_generations(self):
        self.spec["generations"].reverse()
        with self.assertRaises(ValueError):
            self.publish()
        self.spec["generations"].reverse()
        self.spec["generations"].pop()
        with self.assertRaises(ValueError):
            self.publish()

    def test_changed_source(self):
        (self.root / "1").write_bytes((self.root / "0").read_bytes())
        with self.assertRaises(ValueError):
            self.publish()

    def test_missing_and_conflicting_replay(self):
        path = self.root / "1.events"
        lines = path.read_text().splitlines()
        for bad in [lines[:1], [lines[1]], lines + [lines[0].replace('demo', 'oops')]]:
            path.write_text("\n".join(bad))
            with self.assertRaises(ValueError):
                self.publish()
            self.assertFalse((self.root / "archive").exists())
