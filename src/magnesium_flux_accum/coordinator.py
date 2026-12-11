"""Top-level pipeline coordinator propagating epoch state across all 7 domain modules."""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import replace
from typing import Any, Sequence

from .alloy_equiv_probe import AlloyEquivProbeService, generate_synthetic_taps
from .crucible_tap_intake import CrucibleTapIntakeService, CrucibleTapRecord
from .dross_assay_scaler import DrossAssayScalerService
from .hearth_shard_merge import HearthShardAccumulator, HearthShardMergeService
from .oxide_burst_gate import (
    HearthQuarantineManager,
    OxideBurstGateService,
    QuarantinePolicy,
    QuarantineReport,
)
from .refining_grad_step import RefiningFluxState, RefiningGradStepService
from .smelt_epoch_db import SmeltEpochDbService, SmeltEpochRule

_MAX_RETRACTABLE_HISTORY = 128


class SmeltingCoordinator:
    """Thread-safe orchestrator for magnesium refining tap alignment and epoch lifecycle."""

    def __init__(
        self,
        db_path: str = ":memory:",
        quarantine_policy: QuarantinePolicy | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self.db = SmeltEpochDbService(db_path=db_path)
        self.intake = CrucibleTapIntakeService()
        self.scaler = DrossAssayScalerService()
        self.gate = OxideBurstGateService()
        self.merge = HearthShardMergeService()
        self.grad = RefiningGradStepService()
        self.probe = AlloyEquivProbeService()

        active_rule = self.db.get_active_rule()
        self._grad_state: RefiningFluxState = self.grad.initial_state(active_rule)
        self._quarantine_policy = quarantine_policy or QuarantinePolicy()
        self.quarantine = HearthQuarantineManager(
            rule=active_rule,
            policy=self._quarantine_policy,
            states=self._load_quarantine_states(active_rule.epoch_version),
        )
        self._last_quarantine_report: QuarantineReport | None = None
        self._hearth_accs: dict[str, HearthShardAccumulator] = {}
        self._commit_shards: OrderedDict[str, dict[str, HearthShardAccumulator]] = OrderedDict()
        self._latest_watermark_ms: int = 0
        self._last_isolated_hearths: tuple[str, ...] = self.quarantine.isolated_hearths()
        self._last_digest: str = ""

    def _load_quarantine_states(self, epoch_version: int) -> list[Any]:
        """Load persisted quarantine state DTOs for an epoch from SQLite."""
        from .oxide_burst_gate import HearthQuarantineState

        return [
            HearthQuarantineState.from_dict(payload)
            for payload in self.db.load_quarantine_states(epoch_version)
        ]

    def _sync_epoch_isolation(self, active_rule: SmeltEpochRule) -> bool:
        isolated_state, changed = self.grad.isolate_if_epoch_changed(self._grad_state, active_rule)
        if changed:
            self._grad_state = isolated_state
            self._hearth_accs = {}
            self._commit_shards.clear()
            self._last_digest = ""
            # Quarantine is scoped to a refining epoch: load that epoch's
            # durable alarm state (empty for a freshly published generation).
            self.quarantine.rebind(
                active_rule,
                states=self._load_quarantine_states(active_rule.epoch_version),
            )
            self._last_quarantine_report = None
            self._last_isolated_hearths = self.quarantine.isolated_hearths()
        return changed

    def _persist_quarantine_report(
        self,
        report: QuarantineReport,
        commit_key: str,
        watermark_ms: int,
    ) -> None:
        """Persist quarantine state rows and lifecycle audit events."""
        for state in report.states:
            self.db.upsert_quarantine_state(
                epoch_version=state.epoch_version,
                hearth_id=state.hearth_id,
                status=state.status,
                reason_code=state.last_reason_code,
                state_payload=state.to_dict(),
                updated_at_ms=state.updated_at_ms,
            )
        for decision in report.decisions:
            if decision.reason_code == "oxide_limit_exceeded_isolate":
                event_type = "quarantine_started"
            elif decision.reason_code == "clean_confirmation_complete_release":
                event_type = "quarantine_released"
            elif decision.reason_code == "oxide_spike_reaffirmed_hold":
                event_type = "quarantine_reaffirmed"
            elif decision.action == "hold":
                event_type = "quarantine_held"
            else:
                continue
            self.db.record_quarantine_event(
                epoch_version=decision.epoch_version,
                hearth_id=decision.hearth_id,
                event_type=event_type,
                reason_code=decision.reason_code,
                oxide_ppm=decision.oxide_ppm,
                peak_oxide_ppm=decision.peak_oxide_ppm,
                clean_streak=decision.clean_streak,
                clean_required=decision.clean_required,
                commit_key=commit_key,
                watermark_ms=watermark_ms,
                detail=decision.to_dict(),
            )

    def _effective_summary(self, rule: SmeltEpochRule, isolated: set[str]):
        """Reduce only hearths that are currently outside quarantine."""
        effective_accs = {
            hearth_id: acc
            for hearth_id, acc in self._hearth_accs.items()
            if hearth_id not in isolated
        }
        return self.merge.summarize(effective_accs, epoch_version=rule.epoch_version)

    def submit_tap_batch(
        self,
        commit_key: str,
        records: Sequence[CrucibleTapRecord],
        watermark_ms: int,
        exclude_isolated: bool = False,
    ) -> dict[str, Any]:
        """Ingest, scale, gate, reduce, step, and checkpoint one batch idempotently.

        Oxide-driven hearth quarantine is always enforced by the persistent
        lifecycle manager: quarantined hearths (including those absent from the
        current batch) are removed from scaling and reduction, and their alarm
        survives missing-sample and empty/cleaning batches until the documented
        clean-confirmation release policy is satisfied.
        """
        del exclude_isolated  # wire-compatible; quarantine enforcement is unconditional
        with self._lock:
            existing = self.db.get_commit(commit_key)
            if existing is not None:
                replayed = dict(existing.response_payload)
                replayed["idempotent_replay"] = True
                return replayed

            active_rule = self.db.get_active_rule()
            self._sync_epoch_isolation(active_rule)

            intake_res = self.intake.ingest_batch(records, watermark_ms)
            verdict = self.gate.evaluate_batch(intake_res.active_records, active_rule)

            quarantine_report = self.quarantine.observe_batch(
                intake_res.active_records,
                active_rule,
                observed_at_ms=watermark_ms,
            )
            self._last_quarantine_report = quarantine_report
            self._persist_quarantine_report(
                quarantine_report,
                commit_key=commit_key,
                watermark_ms=watermark_ms,
            )

            isolated_set = set(quarantine_report.effective_isolated_hearths)
            self._last_isolated_hearths = tuple(sorted(isolated_set))

            # Scale only the hearths that remain in production for this batch,
            # so the ratio is exactly the whole-batch calculation over the
            # non-quarantined hearths.  The gate still scored every active
            # record above to drive detection and per-sample weights.
            eligible_records = tuple(
                rec for rec in intake_res.active_records if rec.hearth_id not in isolated_set
            )
            stats, scaled = self.scaler.fit_transform(eligible_records)

            merge_verdict = replace(
                verdict,
                isolated_hearths=tuple(sorted(isolated_set)),
            )
            batch_shards = self.merge.build_hearth_accumulators(
                scaled, merge_verdict, exclude_isolated=True
            )

            self._hearth_accs = self.merge.merge_shard_maps(
                [self._hearth_accs, batch_shards],
                epoch_version=active_rule.epoch_version,
            )
            summary = self._effective_summary(active_rule, isolated_set)
            step_outcome = self.grad.apply_merged_summary(
                state=self._grad_state,
                summary=summary,
                rule=active_rule,
                effective_decay_scale=verdict.adaptive_decay_hint,
            )
            self._grad_state = step_outcome.state
            self._latest_watermark_ms = max(self._latest_watermark_ms, watermark_ms)
            self._last_digest = summary.merged_digest

            self._commit_shards[commit_key] = batch_shards
            while len(self._commit_shards) > _MAX_RETRACTABLE_HISTORY:
                self._commit_shards.popitem(last=False)

            for hearth_id, acc in sorted(batch_shards.items()):
                self.db.save_hearth_snapshot(
                    epoch_version=active_rule.epoch_version,
                    hearth_id=hearth_id,
                    sample_count=acc.sample_count,
                    grad_vector=acc.mean_grad(),
                    digest=acc.digest,
                )

            payload: dict[str, Any] = {
                "commit_key": commit_key,
                "idempotent_replay": False,
                "epoch_version": active_rule.epoch_version,
                "watermark_ms": watermark_ms,
                "active_count": len(intake_res.active_records),
                "masked_count": len(intake_res.masked_records),
                "future_quarantined_count": len(intake_res.future_quarantined),
                "isolated_hearths": list(self._last_isolated_hearths),
                "burst_detected": verdict.burst_detected,
                "batch_burst_detected": verdict.burst_detected,
                "quarantine_alarm_active": bool(isolated_set),
                "quarantine": quarantine_report.to_dict(),
                "scaler_stats": stats.to_dict(),
                "grad_vector": list(summary.mean_grad),
                "flux_weights": list(step_outcome.state.flux_weights),
                "applied_samples": step_outcome.applied_samples,
                "was_clipped": step_outcome.was_clipped,
                "merged_digest": summary.merged_digest,
                "intake_digest": intake_res.intake_digest,
            }
            self.db.commit_batch(
                commit_key=commit_key,
                epoch_version=active_rule.epoch_version,
                watermark_ms=watermark_ms,
                active_count=len(intake_res.active_records),
                digest=summary.merged_digest,
                response_payload=payload,
            )
            return payload

    def retract_committed_batch(
        self,
        commit_key: str,
        reason: str = "late_shard_retract",
    ) -> dict[str, Any]:
        """Idempotently retract a previously committed batch from active hearth accumulators."""
        with self._lock:
            active_rule = self.db.get_active_rule()
            shards = self._commit_shards.get(commit_key)
            if not shards:
                marked = self.db.record_retraction(commit_key, reason=reason)
                return {
                    "commit_key": commit_key,
                    "retracted": marked,
                    "retracted_samples": 0,
                    "epoch_version": active_rule.epoch_version,
                    "merged_digest": self._last_digest,
                }

            retracted_total = 0
            any_applied = False
            for hearth_id, shard_acc in sorted(shards.items()):
                base_acc = self._hearth_accs.get(hearth_id)
                if base_acc is None or base_acc.epoch_version != shard_acc.epoch_version:
                    continue
                receipt = self.merge.retract_shard(
                    shard_id=f"{commit_key}:{hearth_id}",
                    base=base_acc,
                    late_shard=shard_acc,
                )
                if receipt.applied:
                    any_applied = True
                    retracted_total += receipt.retracted_samples
                    self._hearth_accs[hearth_id] = receipt.updated_accumulator

            self.db.record_retraction(commit_key, reason=reason)
            # Retraction is a ledger correction: report the exact raw reduction
            # state so the reversible-retraction invariant holds regardless of
            # the current quarantine view used by batch receipts.
            summary = self.merge.summarize(self._hearth_accs, epoch_version=active_rule.epoch_version)
            self._last_digest = summary.merged_digest
            return {
                "commit_key": commit_key,
                "retracted": any_applied,
                "retracted_samples": retracted_total,
                "epoch_version": active_rule.epoch_version,
                "remaining_samples": summary.total_count,
                "merged_digest": summary.merged_digest,
            }

    def publish_epoch(
        self,
        expected_version: int,
        flux_clip_norm: float,
        oxide_alert_ceiling: float,
        decay_factor: float,
        step_rate: float,
        weight_temp: float = 10.0,
        reason: str = "recipe_update",
    ) -> dict[str, Any]:
        """Publish a new refining rule epoch and isolate stale accumulators."""
        with self._lock:
            rule = self.db.publish_epoch(
                expected_version=expected_version,
                flux_clip_norm=flux_clip_norm,
                oxide_alert_ceiling=oxide_alert_ceiling,
                decay_factor=decay_factor,
                step_rate=step_rate,
                weight_temp=weight_temp,
                reason=reason,
            )
            isolated = self._sync_epoch_isolation(rule)
            return {
                "rule": rule.to_dict(),
                "accumulator_isolated": isolated,
                "state": self._grad_state.to_dict(),
            }

    def rollback_epoch(
        self,
        target_epoch: int,
        expected_version: int,
        reason: str = "operator_rollback",
    ) -> dict[str, Any]:
        """Rollback to target_epoch with optimistic locking and wipe stale accumulators."""
        with self._lock:
            rule = self.db.rollback_epoch(
                target_epoch=target_epoch,
                expected_version=expected_version,
                reason=reason,
            )
            isolated = self._sync_epoch_isolation(rule)
            return {
                "rule": rule.to_dict(),
                "accumulator_isolated": isolated,
                "state": self._grad_state.to_dict(),
            }

    def quarantine_view(self) -> dict[str, Any]:
        """Return the current persistent quarantine lifecycle view."""
        report = self._last_quarantine_report
        policy = self.quarantine.policy
        rule = self.db.get_active_rule()
        return {
            "epoch_version": self.quarantine.epoch_version,
            "alert_ceiling": rule.oxide_alert_ceiling,
            "recovery_ceiling": policy.recovery_threshold(rule.oxide_alert_ceiling),
            "clean_required": policy.clean_confirmations,
            "alarm_active": bool(self._last_isolated_hearths),
            "effective_isolated_hearths": list(self._last_isolated_hearths),
            "hearth_states": [state.to_dict() for state in self.quarantine.states()],
            "latest_decisions": [d.to_dict() for d in (report.decisions if report else ())],
        }

    def get_state(self) -> dict[str, Any]:
        """Return active epoch rule, flux controller state, and hearth reduction snapshot."""
        with self._lock:
            rule = self.db.get_active_rule()
            isolated_set = set(self._last_isolated_hearths)
            summary = self._effective_summary(rule, isolated_set)
            return {
                "active_rule": rule.to_dict(),
                "latest_watermark_ms": self._latest_watermark_ms,
                "grad_state": self._grad_state.to_dict(),
                "merged_summary": summary.to_dict(),
                "isolated_hearths": list(self._last_isolated_hearths),
                "quarantine": self.quarantine_view(),
                "hearth_snapshots": {
                    hid: acc.to_dict()
                    for hid, acc in sorted(self._hearth_accs.items())
                    if hid not in isolated_set
                },
            }

    def get_audit(self, limit: int = 50) -> dict[str, Any]:
        """Return epoch history, commits/retractions, and persisted hearth checkpoints."""
        with self._lock:
            trail = self.db.fetch_audit_trail(limit=limit)
            return {
                "active_rule": trail.active_rule.to_dict(),
                "epoch_history": [e.to_dict() for e in trail.epoch_history],
                "commits": [c.to_dict() for c in trail.commits],
                "snapshots": [s.to_dict() for s in trail.snapshots],
                "quarantine_events": [e.to_dict() for e in trail.quarantine_events],
                "quarantine_states": list(trail.quarantine_states),
            }

    def run_demo(self) -> dict[str, Any]:
        """Run an end-to-end synthetic magnesium refining batch alignment demo."""
        watermark_ms = 1_700_010_000_000
        records = generate_synthetic_taps(count=48, watermark_ms=watermark_ms, seed=9910)
        rule = self.db.get_active_rule()
        parity = self.probe.run_five_mode_parity(records, watermark_ms, rule)
        commit_res = self.submit_tap_batch("demo-batch-001", records, watermark_ms)
        return {
            "service": "magnesium_flux_accum",
            "active_epoch": rule.epoch_version,
            "watermark_ms": watermark_ms,
            "parity": parity.to_dict(),
            "batch_result": {
                "active_count": commit_res["active_count"],
                "masked_count": commit_res["masked_count"],
                "future_quarantined_count": commit_res["future_quarantined_count"],
                "isolated_hearths": commit_res["isolated_hearths"],
                "quarantine": commit_res["quarantine"],
                "grad_vector": commit_res["grad_vector"],
                "flux_weights": commit_res["flux_weights"],
                "checkpoint_digest": commit_res["merged_digest"],
            },
        }

    def run_fault_replay(self) -> dict[str, Any]:
        """Verify five-mode parity, purge isolation, late retraction, and rollback isolation."""
        watermark_ms = 1_700_020_000_000
        base_records = generate_synthetic_taps(
            count=36,
            watermark_ms=watermark_ms,
            seed=9910,
            include_purge_pads=6,
            include_future=3,
        )
        rule_v1 = self.db.get_active_rule()
        parity = self.probe.run_five_mode_parity(base_records, watermark_ms, rule_v1)

        clean_records = [r for r in base_records if not r.is_purge_pad and r.sample_ts_ms <= watermark_ms]
        shard_a = clean_records[:24]
        shard_b = clean_records[24:]

        res_a = self.submit_tap_batch("replay-shard-a", shard_a, watermark_ms)
        digest_after_a = res_a["merged_digest"]
        replay_a = self.submit_tap_batch("replay-shard-a", shard_a, watermark_ms)
        self.submit_tap_batch("replay-shard-b", shard_b, watermark_ms)
        retract_res = self.retract_committed_batch("replay-shard-b", reason="late_slag_fault")
        retraction_exact = retract_res["merged_digest"] == digest_after_a

        self.publish_epoch(
            expected_version=rule_v1.epoch_version,
            flux_clip_norm=1.8,
            oxide_alert_ceiling=35.0,
            decay_factor=0.75,
            step_rate=0.05,
            reason="fault_replay_upgrade",
        )
        rollback_res = self.rollback_epoch(
            target_epoch=rule_v1.epoch_version,
            expected_version=rule_v1.epoch_version + 1,
            reason="fault_replay_rollback",
        )
        rollback_isolated = (
            rollback_res["accumulator_isolated"]
            and rollback_res["state"]["step_index"] == 0
            and rollback_res["state"]["accumulated_samples"] == 0
        )

        all_passed = (
            parity.passed
            and bool(replay_a["idempotent_replay"])
            and retraction_exact
            and rollback_isolated
        )
        return {
            "passed": all_passed,
            "five_mode_parity": parity.to_dict(),
            "idempotent_replay_verified": bool(replay_a["idempotent_replay"]),
            "late_retraction_exact": retraction_exact,
            "rollback_accumulator_isolated": rollback_isolated,
            "digest_after_a": digest_after_a,
            "digest_after_retract": retract_res["merged_digest"],
        }

    def run_quarantine_replay(self) -> dict[str, Any]:
        """Exercise the full oxide quarantine lifecycle and backfill equivalence."""
        import tempfile

        wm = 1_700_030_000_000

        def tap(tap_id: str, hearth: str, oxide: float, ts_offset: int = 0, purge: bool = False):
            return CrucibleTapRecord(
                tap_id=tap_id,
                hearth_id=hearth,
                sample_ts_ms=wm - 10_000 + ts_offset,
                flux_ratio_ppm=1e8 + 12.0 + ts_offset * 0.01,
                oxide_ppm=oxide,
                bath_temp_c=1e7 + 685.0,
                target_dross_delta=-0.2 + 0.01 * ts_offset,
                is_purge_pad=purge,
            )

        stages: dict[str, Any] = {}

        # 1) Alert batch: H03 spikes while other hearths stay constant.
        alert_records = [
            tap("Q-A-H01-1", "H01", 18.0, 1),
            tap("Q-A-H02-1", "H02", 21.0, 2),
            tap("Q-A-H04-1", "H04", 19.0, 3),
            tap("Q-A-H03-C", "H03", 20.0, 4),
            tap("Q-A-H03-S", "H03", 88.0, 5),
        ]
        res_alert = self.submit_tap_batch("q-replay-alert", alert_records, wm)
        stages["alert"] = {
            "isolated": res_alert["isolated_hearths"],
            "reasons": [d["reason_code"] for d in res_alert["quarantine"]["decisions"]],
            "digest": res_alert["merged_digest"],
            "grad_vector": res_alert["grad_vector"],
        }
        alert_ok = res_alert["isolated_hearths"] == ["H03"]
        alert_reason_ok = any(
            d["reason_code"] == "oxide_limit_exceeded_isolate"
            and d["hearth_id"] == "H03"
            for d in res_alert["quarantine"]["decisions"]
        )

        # Reference: whole-batch reduction over the remaining hearths only.
        remaining_records = [r for r in alert_records if r.hearth_id != "H03"]
        ref_stats, ref_scaled = self.scaler.fit_transform(remaining_records)
        ref_rule = self.db.get_active_rule()
        ref_verdict = self.gate.evaluate_batch(alert_records, ref_rule)
        ref_merge_verdict = replace(ref_verdict, isolated_hearths=("H03",))
        ref_shards = self.merge.build_hearth_accumulators(
            ref_scaled, ref_merge_verdict, exclude_isolated=True
        )
        ref_summary = self.merge.summarize(ref_shards, epoch_version=ref_rule.epoch_version)
        ratio_max_delta = max(
            abs(a - b) for a, b in zip(res_alert["grad_vector"], ref_summary.mean_grad)
        )
        ratio_match = (
            ratio_max_delta < 1e-12
            and res_alert["merged_digest"] == ref_summary.merged_digest
            and ref_stats.sample_count == len(remaining_records) == 3
        )
        stages["alert_reference"] = {
            "ref_grad_vector": list(ref_summary.mean_grad),
            "ref_digest": ref_summary.merged_digest,
            "max_grad_delta": ratio_max_delta,
            "remaining_count": ref_stats.sample_count,
        }

        # 2) Next batch without any H03 sample: alarm must persist.
        missing_records = [
            tap("Q-B-H01-1", "H01", 18.4, 11),
            tap("Q-B-H02-1", "H02", 20.2, 12),
            tap("Q-B-H04-1", "H04", 19.6, 13),
        ]
        res_missing = self.submit_tap_batch("q-replay-missing", missing_records, wm + 10_000)
        stages["missing_sample"] = {
            "isolated": res_missing["isolated_hearths"],
            "h03_reason": next(
                (d["reason_code"] for d in res_missing["quarantine"]["decisions"] if d["hearth_id"] == "H03"),
                None,
            ),
        }
        missing_ok = res_missing["isolated_hearths"] == ["H03"]
        missing_reason_ok = (
            stages["missing_sample"]["h03_reason"] == "hearth_sample_missing_hold"
        )

        # 3) Cleaning/empty batch (purge pads only): must not clear the alarm.
        purge_records = [
            tap("Q-C-PURGE-H03", "H03", 9999.0, 21, purge=True),
            tap("Q-C-PURGE-H01", "H01", 9999.0, 22, purge=True),
        ]
        res_purge = self.submit_tap_batch("q-replay-purge", purge_records, wm + 20_000)
        stages["cleaning_empty"] = {
            "isolated": res_purge["isolated_hearths"],
            "h03_reason": next(
                (d["reason_code"] for d in res_purge["quarantine"]["decisions"] if d["hearth_id"] == "H03"),
                None,
            ),
            "active_count": res_purge["active_count"],
            "masked_count": res_purge["masked_count"],
        }
        purge_ok = res_purge["isolated_hearths"] == ["H03"]
        purge_reason_ok = (
            stages["cleaning_empty"]["h03_reason"] == "empty_or_purge_batch_no_evidence"
            and res_purge["active_count"] == 0
        )

        # 4) First clean H03 reading: confirmation progress, still isolated.
        clean_1 = [tap("Q-D-H03-1", "H03", 20.5, 31)]
        res_clean_1 = self.submit_tap_batch("q-replay-clean-1", clean_1, wm + 30_000)
        d1 = next(d for d in res_clean_1["quarantine"]["decisions"] if d["hearth_id"] == "H03")
        stages["clean_confirmation_1"] = {
            "isolated": res_clean_1["isolated_hearths"],
            "reason": d1["reason_code"],
            "streak": d1["clean_streak"],
            "required": d1["clean_required"],
            "explanation": d1["explanation"],
        }
        progress_ok = (
            res_clean_1["isolated_hearths"] == ["H03"]
            and d1["reason_code"] == "clean_confirmation_progress"
            and d1["clean_streak"] == 1
        )

        # 5) Second consecutive clean reading: release with an explicit receipt.
        clean_2 = [tap("Q-E-H03-2", "H03", 21.2, 41)]
        res_clean_2 = self.submit_tap_batch("q-replay-clean-2", clean_2, wm + 40_000)
        d2 = next(d for d in res_clean_2["quarantine"]["decisions"] if d["hearth_id"] == "H03")
        stages["release"] = {
            "isolated": res_clean_2["isolated_hearths"],
            "released": res_clean_2["quarantine"]["released"],
            "reason": d2["reason_code"],
            "explanation": d2["explanation"],
        }
        release_ok = (
            res_clean_2["isolated_hearths"] == []
            and res_clean_2["quarantine"]["released"] == ["H03"]
            and d2["reason_code"] == "clean_confirmation_complete_release"
        )

        # 6) Out-of-order spike + constant backfill parity against whole batch.
        backfill_records = generate_synthetic_taps(
            count=40, watermark_ms=wm, seed=2611, include_purge_pads=0, include_future=0
        )
        # Force a decisive H02 spike embedded among constant readings.
        backfill_records.append(
            tap("Q-BF-SPIKE-H02", "H02", 91.0, 9_999)
        )
        backfill_report = self.probe.run_quarantine_backfill_parity(
            backfill_records, wm, self.db.get_active_rule(), policy=self._quarantine_policy
        )
        stages["backfill_parity"] = backfill_report.to_dict()
        backfill_ok = backfill_report.passed

        # 7) Service interruption recovery on a file-backed database: a brand new
        #    coordinator must reload the quarantine alarm, and an empty cleaning
        #    batch must not clear it.
        restart_ok = False
        restart_detail: dict[str, Any] = {}
        with tempfile.TemporaryDirectory(prefix="magnesium-q-") as tmpdir:
            db_file = f"{tmpdir}/smelt-restart.db"
            c1 = SmeltingCoordinator(db_path=db_file, quarantine_policy=self._quarantine_policy)
            try:
                c1.submit_tap_batch(
                    "q-restart-alert",
                    [tap("Q-R-SPIKE", "H02", 80.0, 1), tap("Q-R-OK", "H01", 18.0, 2)],
                    wm,
                )
            finally:
                c1.close()
            c2 = SmeltingCoordinator(db_path=db_file, quarantine_policy=self._quarantine_policy)
            try:
                state_after_restart = c2.get_state()
                reloaded_ok = state_after_restart["isolated_hearths"] == ["H02"]
                empty_res = c2.submit_tap_batch(
                    "q-restart-purge",
                    [tap("Q-R-PURGE", "H02", 9999.0, 3, purge=True)],
                    wm + 5_000,
                )
                empty_holds = empty_res["isolated_hearths"] == ["H02"]
                state_after_empty = c2.get_state()
                state_holds = state_after_empty["isolated_hearths"] == ["H02"]
                events = c2.get_audit(limit=20)["quarantine_events"]
                has_started_event = any(
                    e["hearth_id"] == "H02" and e["event_type"] == "quarantine_started" for e in events
                )
                restart_ok = reloaded_ok and empty_holds and state_holds and has_started_event
                restart_detail = {
                    "reloaded_isolated": state_after_restart["isolated_hearths"],
                    "after_empty_isolated": empty_res["isolated_hearths"],
                    "state_after_empty_isolated": state_after_empty["isolated_hearths"],
                    "quarantine_event_count": len(events),
                }
            finally:
                c2.close()
        stages["restart_recovery"] = restart_detail

        passed = (
            alert_ok
            and alert_reason_ok
            and ratio_match
            and missing_ok
            and missing_reason_ok
            and purge_ok
            and purge_reason_ok
            and progress_ok
            and release_ok
            and backfill_ok
            and restart_ok
        )
        return {
            "passed": passed,
            "summary": {
                "alert_isolation": alert_ok,
                "alert_receipt_explains": alert_reason_ok,
                "ratio_matches_remaining_hearths_batch": ratio_match,
                "missing_sample_keeps_alarm": missing_ok and missing_reason_ok,
                "empty_cleaning_batch_keeps_alarm": purge_ok and purge_reason_ok,
                "clean_confirmation_progress_holds": progress_ok,
                "confirmed_release_with_receipt": release_ok,
                "out_of_order_backfill_parity": backfill_ok,
                "restart_persistence_and_empty_immunity": restart_ok,
            },
            "stages": stages,
        }

    def close(self) -> None:
        """Close underlying database resources."""
        self.db.close()
