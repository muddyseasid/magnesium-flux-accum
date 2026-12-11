"""End-to-end tests for the persistent oxide hearth quarantine lifecycle.

Covers the operational requirements from the task brief:

* an over-limit hearth is hard-excluded and cannot skew the whole-furnace ratio;
* the alarm survives batches with no sample from the hearth;
* isolation is consistent with a whole-batch reduction over the remaining hearths;
* service restart reloads quarantine and empty/cleaning batches never clear it;
* spike + constant readings arriving out of order converge to the whole-batch
  alarm and ratio with strict numerical/digest equivalence;
* release requires hysteretic clean confirmation and every receipt explains the
  isolate / hold / release decision;
* time and memory stay on the existing linear baseline.
"""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout

from magnesium_flux_accum.cli import main as cli_main
from magnesium_flux_accum.coordinator import SmeltingCoordinator
from magnesium_flux_accum.crucible_tap_intake import CrucibleTapRecord
from magnesium_flux_accum.oxide_burst_gate import (
    HearthQuarantineManager,
    QuarantinePolicy,
)
from magnesium_flux_accum.smelt_epoch_db import SmeltEpochRule


def make_tap(
    tap_id: str,
    hearth: str,
    oxide: float,
    *,
    ts_ms: int = 1_700_040_000_000,
    flux: float = 1e8 + 12.0,
    temp: float = 685.0,
    delta: float = -0.2,
    purge: bool = False,
) -> CrucibleTapRecord:
    """Build a deterministic tap record with sensible default assay channels."""
    return CrucibleTapRecord(
        tap_id=tap_id,
        hearth_id=hearth,
        sample_ts_ms=ts_ms,
        flux_ratio_ppm=flux,
        oxide_ppm=oxide,
        bath_temp_c=temp,
        target_dross_delta=delta,
        is_purge_pad=purge,
    )


RULE = SmeltEpochRule(epoch_version=1, oxide_alert_ceiling=45.0, weight_temp=10.0)
FAST_POLICY = QuarantinePolicy(clean_confirmations=2, recovery_hysteresis_ratio=0.9)


class TestQuarantineManagerStateMachine(unittest.TestCase):
    """Unit checks for the pure lifecycle state machine and receipt reasons."""

    def setUp(self) -> None:
        self.manager = HearthQuarantineManager(rule=RULE, policy=FAST_POLICY)

    def test_spike_immediately_quarantines_with_explained_receipt(self) -> None:
        report = self.manager.observe_batch(
            [
                make_tap("T1", "H01", 18.0, ts_ms=1000),
                make_tap("T2", "H03", 88.0, ts_ms=2000),
                make_tap("T3", "H03", 20.0, ts_ms=3000),
            ],
            RULE,
            observed_at_ms=3000,
        )
        self.assertEqual(report.effective_isolated_hearths, ("H03",))
        self.assertEqual(report.newly_isolated, ("H03",))
        decision = next(d for d in report.decisions if d.hearth_id == "H03")
        self.assertEqual(decision.reason_code, "oxide_limit_exceeded_isolate")
        self.assertEqual(decision.action, "isolate")
        self.assertIn("H03", decision.explanation)
        self.assertIn("88.00", decision.explanation)
        state = self.manager.get_state("H03")
        assert state is not None
        self.assertTrue(state.quarantined)
        self.assertEqual(state.peak_oxide_ppm, 88.0)
        self.assertEqual(state.alert_sample_count, 1)

    def test_shuffled_batch_produces_same_quarantine_decision(self) -> None:
        ordered = [
            make_tap("T1", "H01", 18.0, ts_ms=1000),
            make_tap("T2", "H03", 20.0, ts_ms=2000),
            make_tap("T3", "H03", 90.0, ts_ms=3000),
        ]
        shuffled = [ordered[2], ordered[0], ordered[1]]
        r1 = HearthQuarantineManager(rule=RULE, policy=FAST_POLICY).observe_batch(ordered, RULE)
        r2 = HearthQuarantineManager(rule=RULE, policy=FAST_POLICY).observe_batch(shuffled, RULE)
        self.assertEqual(r1.effective_isolated_hearths, r2.effective_isolated_hearths)
        self.assertEqual(
            [d.reason_code for d in r1.decisions if d.hearth_id == "H03"],
            [d.reason_code for d in r2.decisions if d.hearth_id == "H03"],
        )

    def test_missing_hearth_sample_holds_quarantine(self) -> None:
        self.manager.observe_batch([make_tap("S", "H03", 80.0)], RULE)
        self.assertEqual(self.manager.isolated_hearths(), ("H03",))
        report = self.manager.observe_batch(
            [make_tap("O1", "H01", 18.0), make_tap("O2", "H02", 19.0)], RULE
        )
        self.assertEqual(report.effective_isolated_hearths, ("H03",))
        decision = next(d for d in report.decisions if d.hearth_id == "H03")
        self.assertEqual(decision.reason_code, "hearth_sample_missing_hold")
        self.assertEqual(decision.action, "hold")

    def test_empty_and_purge_only_batch_never_clears_alarm(self) -> None:
        self.manager.observe_batch([make_tap("S", "H03", 80.0)], RULE)
        for batch in (
            [],
            [make_tap("P1", "H03", 9999.0, purge=True)],
            [make_tap("P2", "H01", float("nan"), purge=True)],
        ):
            report = self.manager.observe_batch(batch, RULE)
            self.assertEqual(report.effective_isolated_hearths, ("H03",))
            h03 = next((d for d in report.decisions if d.hearth_id == "H03"), None)
            self.assertIsNotNone(h03)
            self.assertEqual(h03.reason_code, "empty_or_purge_batch_no_evidence")

    def test_clean_confirmation_progress_then_release(self) -> None:
        self.manager.observe_batch([make_tap("S", "H03", 80.0)], RULE)
        r1 = self.manager.observe_batch([make_tap("C1", "H03", 20.0)], RULE)
        d1 = next(d for d in r1.decisions if d.hearth_id == "H03")
        self.assertEqual(d1.reason_code, "clean_confirmation_progress")
        self.assertEqual(d1.clean_streak, 1)
        self.assertEqual(d1.clean_required, 2)
        self.assertEqual(r1.effective_isolated_hearths, ("H03",))

        r2 = self.manager.observe_batch([make_tap("C2", "H03", 21.0)], RULE)
        d2 = next(d for d in r2.decisions if d.hearth_id == "H03")
        self.assertEqual(d2.reason_code, "clean_confirmation_complete_release")
        self.assertEqual(d2.action, "release")
        self.assertEqual(r2.released, ("H03",))
        self.assertEqual(r2.effective_isolated_hearths, ())
        state = self.manager.get_state("H03")
        assert state is not None
        self.assertEqual(state.status, "ACTIVE")
        self.assertEqual(state.release_count, 1)
        self.assertIn("解除隔离", d2.explanation)

    def test_borderline_band_reading_resets_confirmation(self) -> None:
        policy = QuarantinePolicy(clean_confirmations=2, recovery_ceiling=40.0)
        manager = HearthQuarantineManager(rule=RULE, policy=policy)
        manager.observe_batch([make_tap("S", "H03", 80.0)], RULE)
        manager.observe_batch([make_tap("C1", "H03", 20.0)], RULE)  # streak 1
        report = manager.observe_batch([make_tap("B1", "H03", 43.0)], RULE)  # band: >40 <=45
        d = next(d for d in report.decisions if d.hearth_id == "H03")
        self.assertEqual(d.reason_code, "recovery_band_reading_continue_isolation")
        self.assertEqual(d.clean_streak, 0)
        self.assertEqual(report.effective_isolated_hearths, ("H03",))

    def test_re_spike_after_clean_progress_resets_streak(self) -> None:
        self.manager.observe_batch([make_tap("S", "H03", 80.0)], RULE)
        self.manager.observe_batch([make_tap("C1", "H03", 20.0)], RULE)
        report = self.manager.observe_batch([make_tap("S2", "H03", 70.0)], RULE)
        d = next(d for d in report.decisions if d.hearth_id == "H03")
        self.assertEqual(d.reason_code, "oxide_spike_reaffirmed_hold")
        self.assertEqual(d.clean_streak, 0)
        self.assertEqual(report.newly_isolated, ())
        self.assertEqual(report.effective_isolated_hearths, ("H03",))

    def test_state_dict_round_trip_and_policy_validation(self) -> None:
        self.manager.observe_batch([make_tap("S", "H03", 80.0)], RULE)
        payload = self.manager.get_state("H03").to_dict()  # type: ignore[union-attr]
        restored = type(self.manager.get_state("H03")).from_dict(payload)  # type: ignore[union-attr]
        self.assertEqual(restored.hearth_id, "H03")
        self.assertTrue(restored.quarantined)
        self.assertEqual(restored.peak_oxide_ppm, 80.0)
        with self.assertRaises(ValueError):
            QuarantinePolicy(clean_confirmations=0)
        with self.assertRaises(ValueError):
            QuarantinePolicy(recovery_hysteresis_ratio=1.5)


class TestCoordinatorQuarantineLifecycle(unittest.TestCase):
    """Coordinator-level scenarios through the real submit/state/audit path."""

    def setUp(self) -> None:
        self.coord = SmeltingCoordinator(":memory:", quarantine_policy=FAST_POLICY)
        self.wm = 1_700_040_000_000

    def tearDown(self) -> None:
        self.coord.close()

    def _alert_batch(self, commit_key: str = "b-alert") -> dict:
        records = [
            make_tap("A-H01", "H01", 18.0, ts_ms=self.wm - 5000),
            make_tap("A-H02", "H02", 21.0, ts_ms=self.wm - 4000),
            make_tap("A-H04", "H04", 19.0, ts_ms=self.wm - 3000),
            make_tap("A-H03-C", "H03", 20.0, ts_ms=self.wm - 2000),
            make_tap("A-H03-S", "H03", 88.0, ts_ms=self.wm - 1000),
        ]
        return self.coord.submit_tap_batch(commit_key, records, self.wm)

    def test_alert_excludes_hearth_and_matches_remaining_batch_reference(self) -> None:
        result = self._alert_batch()
        self.assertEqual(result["isolated_hearths"], ["H03"])
        self.assertTrue(result["quarantine_alarm_active"])

        # Independent whole-batch reference over exactly the remaining hearths.
        records = [
            make_tap("A-H01", "H01", 18.0, ts_ms=self.wm - 5000),
            make_tap("A-H02", "H02", 21.0, ts_ms=self.wm - 4000),
            make_tap("A-H04", "H04", 19.0, ts_ms=self.wm - 3000),
        ]
        stats, scaled = self.coord.scaler.fit_transform(records)
        verdict = self.coord.gate.evaluate_batch(
            [
                make_tap("A-H01", "H01", 18.0, ts_ms=self.wm - 5000),
                make_tap("A-H02", "H02", 21.0, ts_ms=self.wm - 4000),
                make_tap("A-H04", "H04", 19.0, ts_ms=self.wm - 3000),
                make_tap("A-H03-C", "H03", 20.0, ts_ms=self.wm - 2000),
                make_tap("A-H03-S", "H03", 88.0, ts_ms=self.wm - 1000),
            ],
            RULE,
        )
        from dataclasses import replace

        ref_verdict = replace(verdict, isolated_hearths=("H03",))
        shards = self.coord.merge.build_hearth_accumulators(scaled, ref_verdict, exclude_isolated=True)
        summary = self.coord.merge.summarize(shards, epoch_version=1)
        self.assertEqual(stats.sample_count, 3)
        self.assertLess(
            max(abs(a - b) for a, b in zip(result["grad_vector"], summary.mean_grad)),
            1e-12,
        )
        self.assertEqual(result["merged_digest"], summary.merged_digest)

        state = self.coord.get_state()
        self.assertEqual(state["isolated_hearths"], ["H03"])
        self.assertNotIn("H03", state["hearth_snapshots"])
        self.assertEqual(state["merged_summary"]["total_count"], 3)

    def test_default_exclude_flag_false_still_enforces_quarantine(self) -> None:
        records = [
            make_tap("D-H01", "H01", 18.0),
            make_tap("D-H02", "H02", 66.0),
        ]
        result = self.coord.submit_tap_batch(
            "b-default-flag", records, self.wm, exclude_isolated=False
        )
        self.assertEqual(result["isolated_hearths"], ["H02"])
        self.assertEqual(result["grad_vector"], [0.0, 0.0, 0.0])
        state = self.coord.get_state()
        self.assertEqual(state["grad_state"]["accumulated_samples"], 1)

    def test_alarm_persists_through_missing_and_empty_batches(self) -> None:
        self._alert_batch()
        missing = self.coord.submit_tap_batch(
            "b-missing",
            [make_tap("M-H01", "H01", 18.4, ts_ms=self.wm + 1000),
             make_tap("M-H02", "H02", 20.2, ts_ms=self.wm + 2000)],
            self.wm + 10_000,
        )
        self.assertEqual(missing["isolated_hearths"], ["H03"])
        self.assertEqual(
            next(d for d in missing["quarantine"]["decisions"] if d["hearth_id"] == "H03")["reason_code"],
            "hearth_sample_missing_hold",
        )

        purge = self.coord.submit_tap_batch(
            "b-purge",
            [make_tap("P-H03", "H03", 9999.0, purge=True, ts_ms=self.wm + 11_000)],
            self.wm + 20_000,
        )
        self.assertEqual(purge["isolated_hearths"], ["H03"])
        self.assertEqual(purge["active_count"], 0)
        self.assertEqual(purge["masked_count"], 1)
        self.assertEqual(
            next(d for d in purge["quarantine"]["decisions"] if d["hearth_id"] == "H03")["reason_code"],
            "empty_or_purge_batch_no_evidence",
        )
        self.assertEqual(self.coord.get_state()["isolated_hearths"], ["H03"])

    def test_release_requires_confirmation_and_receipt_explains(self) -> None:
        self._alert_batch()
        first = self.coord.submit_tap_batch(
            "b-clean-1", [make_tap("C1", "H03", 20.0, ts_ms=self.wm + 30_000)], self.wm + 30_000
        )
        self.assertEqual(first["isolated_hearths"], ["H03"])
        d1 = next(d for d in first["quarantine"]["decisions"] if d["hearth_id"] == "H03")
        self.assertEqual(d1["reason_code"], "clean_confirmation_progress")
        self.assertEqual(d1["clean_streak"], 1)

        second = self.coord.submit_tap_batch(
            "b-clean-2", [make_tap("C2", "H03", 21.0, ts_ms=self.wm + 40_000)], self.wm + 40_000
        )
        self.assertEqual(second["isolated_hearths"], [])
        self.assertEqual(second["quarantine"]["released"], ["H03"])
        d2 = next(d for d in second["quarantine"]["decisions"] if d["hearth_id"] == "H03")
        self.assertEqual(d2["reason_code"], "clean_confirmation_complete_release")
        self.assertTrue(d2["explanation"])
        # After release the hearth participates again.
        third = self.coord.submit_tap_batch(
            "b-after-release", [make_tap("C3", "H03", 22.0, ts_ms=self.wm + 50_000)], self.wm + 50_000
        )
        self.assertEqual(third["isolated_hearths"], [])
        self.assertIn("H03", self.coord.get_state()["hearth_snapshots"])

    def test_idempotent_replay_does_not_reapply_quarantine_events(self) -> None:
        records = [make_tap("I-H01", "H01", 18.0), make_tap("I-H03", "H03", 80.0)]
        first = self.coord.submit_tap_batch("idempotent-q", records, self.wm)
        self.assertFalse(first["idempotent_replay"])
        second = self.coord.submit_tap_batch("idempotent-q", records, self.wm)
        self.assertTrue(second["idempotent_replay"])
        self.assertEqual(second["merged_digest"], first["merged_digest"])
        events = [
            e for e in self.coord.get_audit(limit=100)["quarantine_events"]
            if e["commit_key"] == "idempotent-q"
        ]
        started = [e for e in events if e["event_type"] == "quarantine_started"]
        self.assertEqual(len(started), 1)

    def test_quarantine_scoped_by_epoch_and_reloaded_on_rollback(self) -> None:
        self._alert_batch("epoch-q-alert")
        self.assertEqual(self.coord.get_state()["isolated_hearths"], ["H03"])
        self.coord.publish_epoch(
            expected_version=1,
            flux_clip_norm=2.0,
            oxide_alert_ceiling=30.0,
            decay_factor=0.8,
            step_rate=0.06,
            reason="q_epoch_up",
        )
        # New generation starts with no carried quarantine.
        self.assertEqual(self.coord.get_state()["isolated_hearths"], [])
        self.coord.rollback_epoch(
            target_epoch=1, expected_version=2, reason="q_rollback",
        )
        # Rolling back reactivates epoch 1 and reloads its durable alarm state.
        self.assertEqual(self.coord.get_state()["isolated_hearths"], ["H03"])


class TestQuarantineRestartPersistence(unittest.TestCase):
    """Service interruption recovery must reload alarms from SQLite."""

    def test_restart_reloads_quarantine_and_empty_batch_does_not_clear(self) -> None:
        with tempfile.TemporaryDirectory(prefix="q-restart-") as tmpdir:
            db_file = os.path.join(tmpdir, "smelt.db")
            wm = 1_700_050_000_000
            c1 = SmeltingCoordinator(db_path=db_file, quarantine_policy=FAST_POLICY)
            try:
                res = c1.submit_tap_batch(
                    "restart-alert",
                    [
                        make_tap("R1", "H01", 18.0, ts_ms=wm - 1000),
                        make_tap("R2", "H02", 82.0, ts_ms=wm),
                    ],
                    wm,
                )
                self.assertEqual(res["isolated_hearths"], ["H02"])
                # A missing-sample batch before shutdown.
                c1.submit_tap_batch(
                    "restart-missing",
                    [make_tap("R3", "H01", 19.0, ts_ms=wm + 1000)],
                    wm + 10_000,
                )
            finally:
                c1.close()

            c2 = SmeltingCoordinator(db_path=db_file, quarantine_policy=FAST_POLICY)
            try:
                state = c2.get_state()
                self.assertEqual(state["isolated_hearths"], ["H02"])
                h02_state = next(s for s in state["quarantine"]["hearth_states"] if s["hearth_id"] == "H02")
                self.assertTrue(h02_state["isolated"])
                self.assertEqual(h02_state["peak_oxide_ppm"], 82.0)

                empty = c2.submit_tap_batch(
                    "restart-cleaning-empty",
                    [make_tap("R-PURGE", "H02", 9999.0, purge=True, ts_ms=wm + 20_000)],
                    wm + 20_000,
                )
                self.assertEqual(empty["isolated_hearths"], ["H02"])
                self.assertEqual(
                    next(d for d in empty["quarantine"]["decisions"] if d["hearth_id"] == "H02")["reason_code"],
                    "empty_or_purge_batch_no_evidence",
                )
                self.assertEqual(c2.get_state()["isolated_hearths"], ["H02"])

                audit = c2.get_audit(limit=50)
                self.assertTrue(
                    any(e["hearth_id"] == "H02" and e["event_type"] == "quarantine_started"
                        for e in audit["quarantine_events"])
                )
                # The persisted state row survives in the audit view too.
                self.assertTrue(
                    any(s["hearth_id"] == "H02" and s["status"] == "QUARANTINED"
                        for s in audit["quarantine_states"])
                )
            finally:
                c2.close()


class TestQuarantineBackfillParity(unittest.TestCase):
    """Out-of-order spike/constant backfill must equal the whole-batch result."""

    def test_focused_spike_and_constants_all_orders_match_reference(self) -> None:
        from magnesium_flux_accum.alloy_equiv_probe import AlloyEquivProbeService

        wm = 1_700_060_000_000
        records = [
            make_tap(f"C{i}", "H01", 18.0 + i * 0.1, ts_ms=wm - 8000 + i * 1000)
            for i in range(6)
        ] + [
            make_tap(f"D{i}", "H02", 20.0 + i * 0.2, ts_ms=wm - 7000 + i * 1000)
            for i in range(6)
        ] + [
            make_tap("H03-C1", "H03", 22.0, ts_ms=wm - 6000),
            make_tap("H03-C2", "H03", 21.0, ts_ms=wm - 5000),
            make_tap("H03-SPIKE", "H03", 93.0, ts_ms=wm - 4000),
            make_tap("H03-C3", "H03", 20.0, ts_ms=wm - 3000),
        ]
        report = AlloyEquivProbeService().run_quarantine_backfill_parity(
            records, wm, RULE, policy=FAST_POLICY, micro_batch_size=4
        )
        self.assertTrue(report.passed, msg=json.dumps(report.to_dict(), ensure_ascii=False)[:2000])
        self.assertEqual(report.isolated_hearths, ("H03",))
        self.assertLessEqual(report.max_grad_delta, 1e-12)
        self.assertLessEqual(report.max_weight_delta, 1e-12)
        self.assertTrue(report.digests_identical)
        self.assertEqual(len(report.scenarios), 6)  # reference + 5 orderings

    def test_synthetic_dataset_backfill_parity_holds(self) -> None:
        from magnesium_flux_accum.alloy_equiv_probe import AlloyEquivProbeService, generate_synthetic_taps

        wm = 1_700_070_000_000
        records = generate_synthetic_taps(count=40, watermark_ms=wm, seed=2611)
        records.append(make_tap("BF-SPIKE", "H02", 91.0, ts_ms=wm - 500))
        report = AlloyEquivProbeService().run_quarantine_backfill_parity(
            records, wm, SmeltEpochRule(epoch_version=1), policy=FAST_POLICY
        )
        self.assertTrue(report.passed)
        self.assertIn("H02", report.isolated_hearths)
        self.assertTrue(report.digests_identical)


class TestQuarantineHttpAndCli(unittest.TestCase):
    """HTTP receipt/state/audit exposure and the CLI quarantine replay command."""

    def setUp(self) -> None:
        from magnesium_flux_accum.http_api import SmeltingRouter

        self.coord = SmeltingCoordinator(":memory:", quarantine_policy=FAST_POLICY)
        self.router = SmeltingRouter(self.coord)

    def tearDown(self) -> None:
        self.coord.close()

    def test_http_multi_batch_quarantine_receipt_and_state(self) -> None:
        import json as _json

        wm = 1_700_080_000_000
        body = _json.dumps(
            {
                "commit_key": "http-q-1",
                "watermark_ms": wm,
                "records": [
                    {
                        "tap_id": "HQ-1",
                        "hearth_id": "H01",
                        "sample_ts_ms": wm - 1000,
                        "flux_ratio_ppm": 1e8 + 10.1,
                        "oxide_ppm": 18.0,
                        "bath_temp_c": 685.0,
                        "target_dross_delta": -0.3,
                    },
                    {
                        "tap_id": "HQ-2",
                        "hearth_id": "H03",
                        "sample_ts_ms": wm,
                        "flux_ratio_ppm": 1e8 + 10.4,
                        "oxide_ppm": 77.0,
                        "bath_temp_c": 687.0,
                        "target_dross_delta": 0.4,
                    },
                ],
            }
        ).encode("utf-8")
        status, res = self.router.dispatch("POST", "/api/v1/smelting/taps", body)
        self.assertEqual(status, 200)
        self.assertEqual(res["isolated_hearths"], ["H03"])
        h03_decision = next(
            d for d in res["quarantine"]["decisions"] if d["hearth_id"] == "H03"
        )
        self.assertEqual(h03_decision["reason_code"], "oxide_limit_exceeded_isolate")
        self.assertTrue(h03_decision["explanation"])

        # Next batch with no H03: alarm persists over HTTP.
        body2 = _json.dumps(
            {
                "commit_key": "http-q-2",
                "watermark_ms": wm + 10_000,
                "records": [
                    {
                        "tap_id": "HQ-3",
                        "hearth_id": "H01",
                        "sample_ts_ms": wm + 5_000,
                        "flux_ratio_ppm": 1e8 + 10.2,
                        "oxide_ppm": 19.0,
                        "bath_temp_c": 685.2,
                        "target_dross_delta": -0.2,
                    }
                ],
            }
        ).encode("utf-8")
        status2, res2 = self.router.dispatch("POST", "/api/v1/smelting/taps", body2)
        self.assertEqual(status2, 200)
        self.assertEqual(res2["isolated_hearths"], ["H03"])

        status_state, state = self.router.dispatch("GET", "/api/v1/smelting/state")
        self.assertEqual(status_state, 200)
        self.assertEqual(state["isolated_hearths"], ["H03"])
        status_audit, audit = self.router.dispatch("GET", "/api/v1/smelting/audit")
        self.assertEqual(status_audit, 200)
        self.assertTrue(any(e["hearth_id"] == "H03" for e in audit["quarantine_events"]))

    def test_cli_quarantine_replay_command_passes(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["quarantine-replay"])
        self.assertEqual(code, 0, msg=buf.getvalue()[-4000:])
        data = json.loads(buf.getvalue())
        self.assertTrue(data["passed"])
        for key, ok in data["summary"].items():
            self.assertTrue(ok, msg=f"{key} failed: {data['summary']}")


class TestQuarantinePerformanceBudget(unittest.TestCase):
    """New lifecycle overhead must stay linear and the bench baseline must hold."""

    def test_manager_is_bounded_by_hearth_count_under_many_records(self) -> None:
        manager = HearthQuarantineManager(rule=RULE, policy=FAST_POLICY)
        total = 0
        for batch_idx in range(40):
            records = []
            for i in range(100):
                idx = batch_idx * 100 + i
                hearth = f"H{idx % 4:02d}"
                oxide = 90.0 if idx % 37 == 0 else 18.0 + (idx % 7) * 0.4
                records.append(make_tap(f"P-{idx}", hearth, oxide, ts_ms=1_700_000_000_000 + idx))
                total += 1
            manager.observe_batch(records, RULE)
        self.assertEqual(total, 4000)
        self.assertEqual(len(manager.states()), 4)
        # Every spike hearth is still tracked (and at least one is quarantined).
        self.assertTrue(manager.isolated_hearths())

    def test_benchmark_linear_memory_and_throughput_baseline_holds(self) -> None:
        from magnesium_flux_accum.alloy_equiv_probe import AlloyEquivProbeService

        report = AlloyEquivProbeService().run_memory_throughput_bench(
            total_items=600, batch_count=6, rule=SmeltEpochRule(epoch_version=1)
        )
        self.assertTrue(report.linear_memory_ok)
        self.assertLessEqual(report.scaling_ratio, 6.0)
        self.assertGreater(report.items_per_sec, 200.0)
        self.assertGreater(report.peak_mem_bytes, 0)


if __name__ == "__main__":
    unittest.main()
