"""Unit tests for tool_idempotency_journal_guard."""
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

from tool_idempotency_journal_guard import (
    IdempotencyConflictError,
    IdempotencyError,
    IdempotencyGuard,
    JournalStatus,
    LeaseOutcome,
    canonical_idempotency_key,
)
from tool_idempotency_journal_guard.cli import main


class TestToolIdempotencyJournalGuard(unittest.TestCase):
    def test_canonical_key_ignores_dict_order_and_volatile_fields(self) -> None:
        k1, _ = canonical_idempotency_key(
            "send_email",
            {"to": "a@b.com", "meta": {"b": 2, "a": 1}, "ts": 100},
            ignored_fields=("ts",),
        )
        k2, _ = canonical_idempotency_key(
            "send_email",
            {"meta": {"a": 1.0, "b": 2}, "to": "a@b.com", "ts": 999},
            ignored_fields=("ts",),
        )
        self.assertEqual(k1, k2)

    def test_execute_in_flight_and_replay_lifecycle(self) -> None:
        guard = IdempotencyGuard(default_lease_ttl_seconds=30.0)
        d1 = guard.acquire_or_replay("charge_card", {"amt": 42}, "worker-1", now=10.0)
        self.assertEqual(d1.outcome, LeaseOutcome.EXECUTE)
        self.assertIsNotNone(d1.lease_token)

        # Concurrent call while in-flight
        d_inflight = guard.acquire_or_replay("charge_card", {"amt": 42}, "worker-2", now=20.0)
        self.assertEqual(d_inflight.outcome, LeaseOutcome.IN_FLIGHT)

        # Commit success -> subsequent call replays cached result
        guard.commit_success(d1.idempotency_key, d1.lease_token, {"tx": "tx_01"}, now=22.0)
        d_replay = guard.acquire_or_replay("charge_card", {"amt": 42}, "worker-2", now=25.0)
        self.assertEqual(d_replay.outcome, LeaseOutcome.REPLAY)
        self.assertEqual(d_replay.cached_result, {"tx": "tx_01"})

    def test_lease_expiry_and_retryable_failure_recovery(self) -> None:
        guard = IdempotencyGuard(default_lease_ttl_seconds=10.0)
        d1 = guard.acquire_or_replay("deploy", {"env": "staging"}, "w1", now=0.0)
        # Lease expired at t=15 -> worker-2 can take over
        d2 = guard.acquire_or_replay("deploy", {"env": "staging"}, "w2", now=15.0)
        self.assertEqual(d2.outcome, LeaseOutcome.EXECUTE)
        self.assertEqual(d2.attempts, 2)

        # Stale lease token from w1 rejected
        with self.assertRaises(IdempotencyError):
            guard.commit_success(d1.idempotency_key, d1.lease_token, {}, now=16.0)

        # Retryable failure allows re-execution
        guard.commit_failure(d2.idempotency_key, d2.lease_token, "timeout", retryable=True, now=18.0)
        d3 = guard.acquire_or_replay("deploy", {"env": "staging"}, "w3", now=20.0)
        self.assertEqual(d3.outcome, LeaseOutcome.EXECUTE)
        self.assertEqual(d3.attempts, 3)

    def test_explicit_key_conflict_detection_and_prune(self) -> None:
        guard = IdempotencyGuard(default_result_ttl_seconds=50.0)
        d1 = guard.acquire_or_replay("op", {"x": 1}, "w1", now=0.0, explicit_key="req-1")
        guard.commit_success("req-1", d1.lease_token, {"ok": True}, now=1.0)
        with self.assertRaises(IdempotencyConflictError):
            guard.acquire_or_replay("op", {"x": 2}, "w1", now=2.0, explicit_key="req-1")
        self.assertEqual(guard.prune_expired(now=60.0), 1)
        self.assertIsNone(guard.get_entry("req-1"))

    def test_file_persistence_and_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            jpath = os.path.join(tmp, "journal.json")
            out1 = io.StringIO()
            with redirect_stdout(out1):
                rc1 = main([
                    "--journal-file", jpath,
                    "acquire", "--tool", "ping", "--args-json", '{"host":"a"}', "--now", "10",
                ])
            self.assertEqual(rc1, 0)
            acq = json.loads(out1.getvalue())
            self.assertEqual(acq["outcome"], "execute")

            out2 = io.StringIO()
            with redirect_stdout(out2):
                rc2 = main([
                    "--journal-file", jpath,
                    "commit", "--key", acq["idempotency_key"],
                    "--lease-token", acq["lease_token"],
                    "--result-json", '{"status":200}', "--now", "12",
                ])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(out2.getvalue())["status"], JournalStatus.COMPLETED.value)

            out3 = io.StringIO()
            with redirect_stdout(out3):
                rc3 = main([
                    "--journal-file", jpath,
                    "acquire", "--tool", "ping", "--args-json", '{"host":"a"}', "--now", "15",
                ])
            self.assertEqual(rc3, 0)
            self.assertEqual(json.loads(out3.getvalue())["outcome"], "replay")

            err = io.StringIO()
            with redirect_stderr(err):
                rc_err = main(["--journal-file", jpath, "prune", "--now", "999999"])
            self.assertEqual(rc_err, 0)


if __name__ == "__main__":
    unittest.main()
