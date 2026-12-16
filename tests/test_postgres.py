"""Scénarios KAN-6 simulés. Aucun serveur ou exécutable Docker nécessaire."""

import json
import subprocess
import unittest
from unittest.mock import patch

from scripts import check_postgres as pg


TOKEN = "1c7c8b85-9bb6-46a3-bc9b-e4d0caabd62c"


def response(stdout="", stderr="", code=0):
    return subprocess.CompletedProcess([], code, stdout, stderr)


def identity(started="2026-12-16T10:00:00Z", *, address="172.22.0.3", port=5432):
    return response(json.dumps({
        "database": "air_quality", "role": "air_quality_user",
        "address": address, "port": port,
        "started_at": started, "connect": True,
    }))


BAD_PASSWORD = response(stderr="FATAL: password authentication failed", code=2)
BEFORE = [identity(), BAD_PASSWORD, response(TOKEN), response(TOKEN)]
AFTER = identity("2026-12-16T10:01:00Z")


class PostgresCheckTests(unittest.TestCase):
    def setUp(self):
        self.run = self.enterContext(patch.object(pg.subprocess, "run"))
        self.sleep = self.enterContext(patch.object(pg.time, "sleep"))
        self.enterContext(patch.object(pg, "uuid4", return_value=TOKEN))

    def test_insert_select_without_restart(self):
        self.run.side_effect = BEFORE
        result = pg.check()
        self.assertTrue(result["ok"])
        self.assertIsNone(result["persistence_verified"])
        self.assertEqual(self.run.call_count, 4)
        for call in self.run.call_args_list:
            argv = call.args[0]
            self.assertEqual(argv[:7], ["docker", "compose", "exec", "-T", "postgres", "sh", "-ec"])
            self.assertIn("-h postgres -p 5432", argv[-1])
            self.assertNotIn("restart", argv)
        insert = self.run.call_args_list[2].kwargs["input"]
        self.assertIn("INSERT INTO ta13_diagnostics.kan6_persistence", insert)
        self.assertIn(TOKEN, insert)
        self.assertNotIn("DROP", insert)

    def test_reject_loopback_socket_or_unexpected_endpoint_before_writing(self):
        for address, port in [
            ("127.0.0.1", 5432), ("127.0.0.8", 5432), ("::1", 5432),
            ("::ffff:127.0.0.1", 5432), (None, None), ("0.0.0.0", 5432),
            ("172.22.0.3", 5555), ("not-an-address", 5432),
        ]:
            with self.subTest(address=address, port=port):
                self.run.reset_mock()
                self.run.side_effect = [identity(address=address, port=port)]
                result = pg.check(restart=True)
                self.assertFalse(result["ok"])
                self.assertEqual(result["failed_step"], "tcp_auth")
                self.assertEqual(self.run.call_count, 1)

    def test_ipv6_bridge_and_explicit_invalid_password(self):
        self.run.side_effect = [identity(address="fd00:1::23"), *BEFORE[1:]]
        self.assertTrue(pg.check()["ok"])
        valid, invalid = self.run.call_args_list[:2]
        self.assertIn("${POSTGRES_PASSWORD:?}", valid.args[0][-1])
        self.assertNotIn("POSTGRES_PASSWORD", invalid.args[0][-1])
        self.assertIn("kan6-invalid-", invalid.args[0][-1])

    def test_restart_with_delayed_readiness(self):
        self.run.side_effect = BEFORE + [
            response(), response(code=2), identity(), AFTER, response(TOKEN),
        ]
        result = pg.check(restart=True)
        self.assertTrue(result["ok"])
        self.assertTrue(result["persistence_verified"])
        self.assertEqual(self.sleep.call_count, 3)
        calls = self.run.call_args_list
        self.assertEqual(calls[4].args[0], ["docker", "compose", "restart", "postgres"])
        self.assertEqual(calls[3].kwargs["input"], calls[-1].kwargs["input"])

    def test_invalid_password_must_be_rejected_for_the_right_reason(self):
        for failure in [response("1"), response(stderr="connection refused", code=2)]:
            with self.subTest(failure=failure):
                self.run.side_effect = [identity(), failure]
                result = pg.check()
                self.assertFalse(result["ok"])
                self.assertEqual(result["failed_step"], "invalid_password_rejected")

    def test_missing_marker_after_restart(self):
        self.run.side_effect = BEFORE + [response(), AFTER, response("")]
        result = pg.check(restart=True)
        self.assertFalse(result["ok"])
        self.assertFalse(result["persistence_verified"])
        self.assertEqual(result["failed_step"], "select_after_restart")

    def test_no_confirmation_if_instance_never_changes(self):
        self.run.side_effect = BEFORE + [response(), identity()]
        with patch.object(pg.time, "monotonic", side_effect=[0, 1, 66]):
            result = pg.check(restart=True)
        self.assertFalse(result["ok"])
        self.assertEqual(result["failed_step"], "restart_postgres")
        self.assertIsNone(result["persistence_verified"])

    def test_no_secret_or_raw_docker_error_in_report(self):
        self.run.side_effect = [response(stderr="password=confidential", code=1)]
        result = pg.check()
        self.assertFalse(result["ok"])
        self.assertNotIn("confidential", json.dumps(result))
        self.assertEqual(result["failed_step"], "tcp_auth")

    def test_timeout_never_exposes_command(self):
        self.run.side_effect = subprocess.TimeoutExpired("hidden", 1)
        result = pg.check()
        self.assertFalse(result["ok"])
        self.assertNotIn("hidden", json.dumps(result))


if __name__ == "__main__":
    unittest.main()
