import base64
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from order_archive import canonical
from order_distribute import distribute, stage


class DistributionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.file = Path(tmp.name) / "proof"
        self.doc = dict(version=1, archive="1"*64, publication="a", field="seq",
                        groups=[0, 1], orders={"1": [2, 0, 1]})
        self.targets = ["east/logs", "west/logs"]
        self.pin = self.write(self.doc)

    def write(self, doc):
        data = canonical(doc) + b"\n"
        self.file.write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    def run_plan(self, send=False):
        with redirect_stdout(io.StringIO()):
            return distribute(self.file, self.pin, "a", "1"*64, self.targets, send)

    @patch("order_distribute.stage")
    def test_explicit_targets_only(self, send):
        name = self.run_plan()
        send.assert_not_called()
        self.run_plan(True)
        self.assertEqual([call.args[:3] for call in send.call_args_list],
                         [("east", "logs", name), ("west", "logs", name)])
        self.assertEqual(base64.b64decode(send.call_args.args[3]), self.file.read_bytes())

    @patch("order_distribute.stage")
    def test_reject_all_before_first_contact(self, send):
        for bad in ["west/", "/logs", "east/logs", "west/..", "west/logs?x"]:
            self.targets = ["east/logs", bad]
            with self.assertRaises(ValueError):
                self.run_plan(True)
        self.targets = ["east/logs"]
        for override in [dict(publication="b"), dict(archive="2"*64), dict(groups=[0, 0]),
                         dict(orders={"2": [0, 1]}), dict(orders={"1": [1, 1]}), dict(entries=["line"])]:
            self.pin = self.write(self.doc | override)
            with self.assertRaises(ValueError):
                self.run_plan(True)
        self.file.write_bytes(b"truncated")
        with self.assertRaises(ValueError):
            self.run_plan(True)
        send.assert_not_called()

    @patch("order_distribute.stage")
    def test_partial_failure_stops_rollout_and_can_retry(self, send):
        self.targets.append("third/logs")
        send.side_effect = [None, subprocess.TimeoutExpired("kubectl", 30)]
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_plan(True)
        self.assertEqual(send.call_count, 2)
        send.reset_mock()
        send.side_effect = None
        self.run_plan(True)
        self.assertEqual(send.call_count, 3)

    @patch("order_distribute.subprocess.run")
    def test_lost_create_reply_requires_matching_readback(self, run):
        expected = dict(metadata=dict(namespace="logs", name="name"), immutable=True,
                        type="Opaque", data={"order.proof": "YQ=="})
        run.side_effect = [subprocess.TimeoutExpired("kubectl", 30),
                           subprocess.CompletedProcess([], 0, stdout=canonical(expected))]
        stage("east", "logs", "name", "YQ==")
        self.assertEqual(run.call_count, 2)

    @patch("order_distribute.subprocess.run")
    def test_exact_readback_required(self, run):
        expected = dict(metadata=dict(namespace="logs", name="name"), immutable=True,
                        type="Opaque", data={"order.proof": "YQ=="})
        for override in [dict(data={"order.proof": "Yg=="}), dict(immutable=False),
                         dict(metadata=dict(namespace="other", name="name")),
                         dict(metadata=dict(namespace="logs", name="name", deletionTimestamp="now"))]:
            run.return_value.stdout = canonical(expected | override)
            with self.assertRaises(ValueError):
                stage("east", "logs", "name", "YQ==")
        run.return_value.stdout = json.dumps(expected).encode()
        stage("east", "logs", "name", "YQ==")
        for call in run.call_args_list:
            self.assertIn(call.args[0][4], ["create", "get"])
