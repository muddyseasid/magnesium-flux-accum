"""Public facade for oxide inclusion burst detection and extreme-score safe weighting."""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, localcontext
from typing import Mapping, Sequence

from magnesium_flux_accum.crucible_tap_intake.dto import CrucibleTapRecord
from magnesium_flux_accum.smelt_epoch_db.dto import SmeltEpochRule

from .dto import (
    QUARANTINE_ACTIVE,
    QUARANTINE_QUARANTINED,
    REASON_ALERT_ISOLATED,
    REASON_ALERT_REAFFIRMED,
    REASON_CLEAN_PROGRESS,
    REASON_EMPTY_BATCH,
    REASON_HEARTH_ABSENT,
    REASON_NO_EVIDENCE,
    REASON_NORMAL,
    REASON_RECOVERY_BAND_HOLD,
    REASON_RELEASED,
    HearthOxideStatus,
    HearthQuarantineState,
    OxideGateVerdict,
    QuarantineDecision,
    QuarantineReport,
)

_EXP_UNDERFLOW_FLOOR = -700.0
_MIN_SAMPLE_WEIGHT = 0.05
_DEFAULT_CLEAN_CONFIRMATIONS = 2
_DEFAULT_RECOVERY_HYSTERESIS_RATIO = 0.9


def stable_logistic_weight(oxide_ppm: float, ceiling_ppm: float, weight_temp: float) -> float:
    """Compute overflow/underflow-safe refining reliability weight in [0.05, 1.0]."""
    if not (math.isfinite(oxide_ppm) and math.isfinite(ceiling_ppm) and math.isfinite(weight_temp)):
        return 0.0
    if weight_temp <= 0.0:
        raise ValueError("weight_temp must be strictly positive")
    # Higher oxide above ceiling reduces sample trust monotonically without overflow.
    z = (ceiling_ppm - oxide_ppm) / weight_temp
    if z >= 0.0:
        if z > 700.0:
            raw = 1.0
        else:
            raw = 1.0 / (1.0 + math.exp(-z))
    else:
        if z < _EXP_UNDERFLOW_FLOOR:
            raw = 0.0
        else:
            exp_z = math.exp(z)
            raw = exp_z / (1.0 + exp_z)
    return _MIN_SAMPLE_WEIGHT + (1.0 - _MIN_SAMPLE_WEIGHT) * raw


def compute_stable_normalized_weights(scores: Mapping[str, float]) -> dict[str, float]:
    """Normalize arbitrary finite risk scores to sum to 1.0 without overflow or underflow."""
    finite_items = [
        (key, float(val))
        for key, val in sorted(scores.items())
        if math.isfinite(val)
    ]
    if not finite_items:
        return {}

    max_score = max(val for _, val in finite_items)
    unnormalized: list[tuple[str, Decimal]] = []
    with localcontext() as ctx:
        ctx.prec = 28
        total = Decimal("0")
        for key, val in finite_items:
            shifted = val - max_score
            if shifted < _EXP_UNDERFLOW_FLOOR:
                weight_dec = Decimal("0")
            else:
                weight_dec = Decimal(repr(math.exp(shifted)))
            unnormalized.append((key, weight_dec))
            total += weight_dec

        if total <= Decimal("0"):
            uniform = 1.0 / len(finite_items)
            return {key: uniform for key, _ in finite_items}
        return {key: float(w / total) for key, w in unnormalized}


class OxideBurstGateService:
    """Monitors oxide inclusion bursts per hearth and isolates outlier furnaces."""

    def score_sample_weight(
        self,
        record: CrucibleTapRecord,
        rule: SmeltEpochRule,
    ) -> float:
        """Compute deterministic per-tap weight governed by the active epoch rule."""
        if record.is_purge_pad or not math.isfinite(record.oxide_ppm):
            return 0.0
        return stable_logistic_weight(
            oxide_ppm=record.oxide_ppm,
            ceiling_ppm=rule.oxide_alert_ceiling,
            weight_temp=rule.weight_temp,
        )

    def evaluate_batch(
        self,
        records: Sequence[CrucibleTapRecord],
        rule: SmeltEpochRule,
    ) -> OxideGateVerdict:
        """Score active records, normalize hearth burst attention, and isolate outliers."""
        active = [
            r
            for r in records
            if not r.is_purge_pad
            and math.isfinite(r.oxide_ppm)
            and bool(r.hearth_id)
        ]
        if not active:
            return OxideGateVerdict(
                epoch_version=rule.epoch_version,
                oxide_alert_ceiling=rule.oxide_alert_ceiling,
                burst_detected=False,
                max_oxide_ppm=0.0,
                sample_weights={},
                hearth_attention_weights={},
                hearth_statuses=(),
                isolated_hearths=(),
                adaptive_decay_hint=1.0,
            )

        sample_weights: dict[str, float] = {}
        hearth_oxides: dict[str, list[float]] = defaultdict(list)
        for rec in sorted(active, key=lambda r: r.canonical_key()):
            sample_weights[rec.tap_id] = self.score_sample_weight(rec, rule)
            hearth_oxides[rec.hearth_id].append(rec.oxide_ppm)

        hearth_risk_scores: dict[str, float] = {}
        for hearth_id, vals in sorted(hearth_oxides.items()):
            peak = max(vals)
            hearth_risk_scores[hearth_id] = (peak - rule.oxide_alert_ceiling) / rule.weight_temp

        attention_weights = compute_stable_normalized_weights(hearth_risk_scores)

        statuses: list[HearthOxideStatus] = []
        isolated: list[str] = []
        overall_max = max(r.oxide_ppm for r in active)

        for hearth_id in sorted(hearth_oxides.keys()):
            vals = hearth_oxides[hearth_id]
            peak = max(vals)
            with localcontext() as ctx:
                ctx.prec = 28
                mean_ox = float(
                    sum((Decimal(repr(v)) for v in vals), Decimal("0")) / Decimal(len(vals))
                )
            is_isolated = peak > rule.oxide_alert_ceiling
            if is_isolated:
                isolated.append(hearth_id)
            statuses.append(
                HearthOxideStatus(
                    hearth_id=hearth_id,
                    sample_count=len(vals),
                    peak_oxide_ppm=peak,
                    mean_oxide_ppm=mean_ox,
                    risk_score=hearth_risk_scores[hearth_id],
                    attention_weight=attention_weights.get(hearth_id, 0.0),
                    isolated=is_isolated,
                )
            )

        isolated_ratio = len(isolated) / len(statuses)
        adaptive_decay_hint = max(0.5, 1.0 - 0.5 * isolated_ratio)

        return OxideGateVerdict(
            epoch_version=rule.epoch_version,
            oxide_alert_ceiling=rule.oxide_alert_ceiling,
            burst_detected=bool(isolated),
            max_oxide_ppm=overall_max,
            sample_weights=sample_weights,
            hearth_attention_weights=attention_weights,
            hearth_statuses=tuple(statuses),
            isolated_hearths=tuple(isolated),
            adaptive_decay_hint=adaptive_decay_hint,
        )

    def filter_isolated_hearths(
        self,
        records: Sequence[CrucibleTapRecord],
        verdict: OxideGateVerdict,
    ) -> tuple[CrucibleTapRecord, ...]:
        """Exclude records belonging to isolated outlier hearths."""
        isolated_set = set(verdict.isolated_hearths)
        return tuple(
            rec
            for rec in records
            if not rec.is_purge_pad and rec.hearth_id not in isolated_set
        )


@dataclass(frozen=True)
class QuarantinePolicy:
    """Tunable release policy balancing early-resume risk against dross delay.

    A hearth is quarantined immediately when any finite real reading exceeds
    ``oxide_alert_ceiling``.  It is released only after ``clean_confirmations``
    consecutive readings at or below ``recovery_ceiling`` (a hysteresis band
    below the alert ceiling when ``recovery_ceiling`` is not given).  Missing
    samples and purge/empty batches never count as clean evidence.
    """

    clean_confirmations: int = _DEFAULT_CLEAN_CONFIRMATIONS
    recovery_hysteresis_ratio: float = _DEFAULT_RECOVERY_HYSTERESIS_RATIO
    recovery_ceiling: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.clean_confirmations, int) or self.clean_confirmations < 1:
            raise ValueError("clean_confirmations must be a positive integer")
        if not (0.0 < self.recovery_hysteresis_ratio <= 1.0):
            raise ValueError("recovery_hysteresis_ratio must lie in (0, 1]")
        if self.recovery_ceiling is not None and not math.isfinite(self.recovery_ceiling):
            raise ValueError("recovery_ceiling must be finite")

    def recovery_threshold(self, alert_ceiling: float) -> float:
        """Resolve the absolute clean-readings threshold for a rule ceiling."""
        if self.recovery_ceiling is not None:
            return float(self.recovery_ceiling)
        return float(alert_ceiling) * float(self.recovery_hysteresis_ratio)


class HearthQuarantineManager:
    """Stateful, persisted-capable hearth quarantine lifecycle.

    The manager is order-stable within a canonicalized batch and keeps only
    fixed-size per-hearth counters.  It never caches raw samples, so memory
    stays linear in the number of hearths rather than the number of taps.
    """

    def __init__(
        self,
        rule: SmeltEpochRule | None = None,
        policy: QuarantinePolicy | None = None,
        states: Sequence[HearthQuarantineState] | None = None,
    ) -> None:
        self._policy = policy or QuarantinePolicy()
        self._epoch_version = rule.epoch_version if rule is not None else 0
        self._alert_ceiling = rule.oxide_alert_ceiling if rule is not None else 0.0
        self._states: dict[str, HearthQuarantineState] = {}
        if states:
            for state in states:
                self._states[state.hearth_id] = state

    @property
    def policy(self) -> QuarantinePolicy:
        """Return the active quarantine policy."""
        return self._policy

    @property
    def epoch_version(self) -> int:
        """Return the epoch this manager currently tracks."""
        return self._epoch_version

    def rebind(
        self,
        rule: SmeltEpochRule,
        states: Sequence[HearthQuarantineState] | None = None,
    ) -> None:
        """Switch the manager to another refining epoch and load its durable state."""
        self._epoch_version = rule.epoch_version
        self._alert_ceiling = rule.oxide_alert_ceiling
        self._states = {}
        if states:
            for state in states:
                if state.epoch_version == rule.epoch_version:
                    self._states[state.hearth_id] = state

    def load_states(self, states: Sequence[HearthQuarantineState]) -> None:
        """Load persisted state records (e.g. after a service restart)."""
        for state in states:
            self._states[state.hearth_id] = state

    def states(self) -> tuple[HearthQuarantineState, ...]:
        """Return all known hearth states in deterministic hearth order."""
        return tuple(self._states[hid] for hid in sorted(self._states))

    def get_state(self, hearth_id: str) -> HearthQuarantineState | None:
        """Return the lifecycle state for one hearth, if known."""
        return self._states.get(hearth_id)

    def isolated_hearths(self) -> tuple[str, ...]:
        """Return the effective quarantined set, including absent hearths."""
        return tuple(
            hid for hid in sorted(self._states) if self._states[hid].quarantined
        )

    def _now_ms(self, observed: Sequence[CrucibleTapRecord] | None = None) -> int:
        if observed:
            return max(int(r.sample_ts_ms) for r in observed)
        return 0

    def _ensure_state(self, hearth_id: str, rule: SmeltEpochRule) -> HearthQuarantineState:
        recovery_ceiling = self._policy.recovery_threshold(rule.oxide_alert_ceiling)
        state = self._states.get(hearth_id)
        if state is None:
            state = HearthQuarantineState(
                hearth_id=hearth_id,
                epoch_version=rule.epoch_version,
                status=QUARANTINE_ACTIVE,
                alert_ceiling=rule.oxide_alert_ceiling,
                recovery_ceiling=recovery_ceiling,
                clean_required=self._policy.clean_confirmations,
            )
            self._states[hearth_id] = state
        else:
            # Rule parameters may be re-applied after a rollback/reload; keep
            # the durable counters but refresh the governing thresholds.
            state.epoch_version = rule.epoch_version
            state.alert_ceiling = rule.oxide_alert_ceiling
            state.recovery_ceiling = recovery_ceiling
            state.clean_required = self._policy.clean_confirmations
        return state

    def observe_batch(
        self,
        records: Sequence[CrucibleTapRecord],
        rule: SmeltEpochRule,
        *,
        observed_at_ms: int | None = None,
    ) -> QuarantineReport:
        """Advance the lifecycle with one canonicalized batch of active records.

        Purge pads, non-finite and identity-less records are ignored (the
        intake already masks them, but the manager is defensive).  Hearths
        absent from the batch keep their prior quarantine state, and an
        evidence-free batch never releases an alarm.
        """
        if rule.epoch_version != self._epoch_version and self._epoch_version != 0:
            # Coordinator drives explicit rebind on epoch change; stay safe.
            self.rebind(rule)
        elif self._epoch_version == 0:
            self._epoch_version = rule.epoch_version
            self._alert_ceiling = rule.oxide_alert_ceiling

        recovery_ceiling = self._policy.recovery_threshold(rule.oxide_alert_ceiling)
        evidence: dict[str, list[CrucibleTapRecord]] = defaultdict(list)
        for rec in records:
            if (
                rec.is_purge_pad
                or not rec.hearth_id
                or not math.isfinite(rec.oxide_ppm)
            ):
                continue
            evidence[rec.hearth_id].append(rec)

        observed_ms = observed_at_ms or self._now_ms(
            [r for vals in evidence.values() for r in vals]
        )
        decisions: list[QuarantineDecision] = []
        newly_isolated: list[str] = []
        released: list[str] = []
        evidence_count = sum(len(vals) for vals in evidence.values())
        observed_hearths = set(evidence)

        for hearth_id in sorted(set(self._states) | observed_hearths):
            state = self._ensure_state(hearth_id, rule)
            previous_status = state.status
            batch_records = sorted(
                evidence.get(hearth_id, ()), key=lambda r: r.canonical_key()
            )

            if not batch_records:
                decision = self._decision_for_absence(
                    state=state,
                    rule=rule,
                    previous_status=previous_status,
                    observed_ms=observed_ms,
                    batch_evidence_empty=evidence_count == 0,
                )
                decisions.append(decision)
                continue

            oxides = [float(r.oxide_ppm) for r in batch_records]
            peak = max(oxides)
            latest = batch_records[-1]
            state.last_sample_at_ms = int(latest.sample_ts_ms)
            state.last_oxide_ppm = float(latest.oxide_ppm)
            state.peak_oxide_ppm = max(state.peak_oxide_ppm, peak)
            state.updated_at_ms = observed_ms

            over_limit = [v for v in oxides if v > rule.oxide_alert_ceiling]
            if over_limit:
                state.status = QUARANTINE_QUARANTINED
                state.alert_sample_count += len(over_limit)
                state.clean_streak = 0
                alert_ts = max(int(r.sample_ts_ms) for r in batch_records if r.oxide_ppm > rule.oxide_alert_ceiling)
                state.last_alert_at_ms = alert_ts
                if state.first_alert_at_ms is None:
                    state.first_alert_at_ms = alert_ts
                if previous_status != QUARANTINE_QUARANTINED:
                    reason_code = REASON_ALERT_ISOLATED
                    action = "isolate"
                    newly_isolated.append(hearth_id)
                    explanation = (
                        f"炉膛 {hearth_id} 氧化夹杂峰值 {peak:.2f}ppm 越限"
                        f"（告警上限 {rule.oxide_alert_ceiling:.2f}ppm），"
                        "立即隔离并从全炉配比归约中剔除，本批及后续批次均不计入。"
                    )
                else:
                    reason_code = REASON_ALERT_REAFFIRMED
                    action = "hold"
                    explanation = (
                        f"炉膛 {hearth_id} 再次出现越限读数（峰值 {peak:.2f}ppm "
                        f"> {rule.oxide_alert_ceiling:.2f}ppm），清洁确认计数清零，"
                        "继续隔离以避免带告警投产。"
                    )
                state.last_reason_code = reason_code
                decisions.append(
                    QuarantineDecision(
                        hearth_id=hearth_id,
                        epoch_version=rule.epoch_version,
                        previous_status=previous_status,
                        status=state.status,
                        action=action,
                        reason_code=reason_code,
                        explanation=explanation,
                        oxide_ppm=float(latest.oxide_ppm),
                        peak_oxide_ppm=peak,
                        clean_streak=0,
                        clean_required=state.clean_required,
                        observed_at_ms=observed_ms,
                    )
                )
                continue

            # No over-limit reading in this batch: accumulate clean evidence in
            # canonical sample order.  Readings inside the hysteresis band do
            # not count as fully clean and reset the confirmation streak.
            band_interrupted = False
            for oxide in oxides:
                if oxide <= recovery_ceiling:
                    state.clean_streak += 1
                else:
                    state.clean_streak = 0
                    band_interrupted = True

            if state.status == QUARANTINE_QUARANTINED:
                if state.clean_streak >= state.clean_required:
                    state.status = QUARANTINE_ACTIVE
                    state.release_count += 1
                    reason_code = REASON_RELEASED
                    action = "release"
                    released.append(hearth_id)
                    explanation = (
                        f"炉膛 {hearth_id} 已连续 {state.clean_streak} 个读数不高于恢复阈值 "
                        f"{recovery_ceiling:.2f}ppm（要求 {state.clean_required} 个，"
                        f"告警上限 {rule.oxide_alert_ceiling:.2f}ppm），"
                        "氧化状态经确认稳定，解除隔离并恢复参与其余炉膛整批配比。"
                    )
                elif band_interrupted:
                    reason_code = REASON_RECOVERY_BAND_HOLD
                    action = "hold"
                    explanation = (
                        f"炉膛 {hearth_id} 出现恢复迟滞区间读数（高于 "
                        f"{recovery_ceiling:.2f}ppm 但未越 {rule.oxide_alert_ceiling:.2f}ppm 上限），"
                        f"连续清洁确认重置（当前 {state.clean_streak}/{state.clean_required}），继续隔离。"
                    )
                else:
                    reason_code = REASON_CLEAN_PROGRESS
                    action = "confirm_clean"
                    explanation = (
                        f"炉膛 {hearth_id} 读数已回落至恢复阈值 "
                        f"{recovery_ceiling:.2f}ppm 以下，连续清洁确认 "
                        f"{min(state.clean_streak, state.clean_required)}/{state.clean_required}；"
                        "为防止复产过早再次越限，本批仍保持隔离、不进入配比。"
                    )
                state.last_reason_code = reason_code
                decisions.append(
                    QuarantineDecision(
                        hearth_id=hearth_id,
                        epoch_version=rule.epoch_version,
                        previous_status=previous_status,
                        status=state.status,
                        action=action,
                        reason_code=reason_code,
                        explanation=explanation,
                        oxide_ppm=float(latest.oxide_ppm),
                        peak_oxide_ppm=peak,
                        clean_streak=state.clean_streak,
                        clean_required=state.clean_required,
                        observed_at_ms=observed_ms,
                    )
                )
            else:
                state.last_reason_code = REASON_NORMAL
                decisions.append(
                    QuarantineDecision(
                        hearth_id=hearth_id,
                        epoch_version=rule.epoch_version,
                        previous_status=previous_status,
                        status=state.status,
                        action="observe",
                        reason_code=REASON_NORMAL,
                        explanation=(
                            f"炉膛 {hearth_id} 本批峰值 {peak:.2f}ppm 未越限"
                            f"（上限 {rule.oxide_alert_ceiling:.2f}ppm），正常参与配比。"
                        ),
                        oxide_ppm=float(latest.oxide_ppm),
                        peak_oxide_ppm=peak,
                        clean_streak=state.clean_streak,
                        clean_required=state.clean_required,
                        observed_at_ms=observed_ms,
                    )
                )

        effective = self.isolated_hearths()
        if not decisions and not self._states:
            decisions = (
                QuarantineDecision(
                    hearth_id="*",
                    epoch_version=rule.epoch_version,
                    previous_status=QUARANTINE_ACTIVE,
                    status=QUARANTINE_ACTIVE,
                    action="none",
                    reason_code=REASON_NO_EVIDENCE,
                    explanation="本批无有效氧化化验记录（空批或全部为清炉/掩码记录），隔离状态无变化。",
                    oxide_ppm=None,
                    peak_oxide_ppm=0.0,
                    clean_streak=0,
                    clean_required=self._policy.clean_confirmations,
                    observed_at_ms=observed_ms,
                ),
            )

        return QuarantineReport(
            epoch_version=rule.epoch_version,
            alert_ceiling=rule.oxide_alert_ceiling,
            recovery_ceiling=recovery_ceiling,
            clean_required=self._policy.clean_confirmations,
            effective_isolated_hearths=effective,
            newly_isolated=tuple(newly_isolated),
            released=tuple(released),
            evidence_sample_count=evidence_count,
            decisions=tuple(decisions),
            states=self.states(),
        )

    # Backwards-friendly alias for callers that prefer the "evaluate" name.
    evaluate_quarantine = observe_batch

    def _decision_for_absence(
        self,
        *,
        state: HearthQuarantineState,
        rule: SmeltEpochRule,
        previous_status: str,
        observed_ms: int,
        batch_evidence_empty: bool,
    ) -> QuarantineDecision:
        if state.quarantined:
            if batch_evidence_empty:
                code = REASON_EMPTY_BATCH
                explanation = (
                    f"本批为清炉/空坩埚或全部为掩码记录，炉膛 {state.hearth_id} "
                    "没有有效氧化化验，空批不能解除告警，隔离继续。"
                )
            else:
                code = REASON_HEARTH_ABSENT
                explanation = (
                    f"本批未取到炉膛 {state.hearth_id} 的有效样本，缺少清洁恢复证据；"
                    "告警与隔离保持，配比继续只按其余在役炉膛整批计算。"
                )
            action = "hold"
            state.last_reason_code = code
            state.updated_at_ms = observed_ms or state.updated_at_ms
            return QuarantineDecision(
                hearth_id=state.hearth_id,
                epoch_version=rule.epoch_version,
                previous_status=previous_status,
                status=state.status,
                action=action,
                reason_code=code,
                explanation=explanation,
                oxide_ppm=None,
                peak_oxide_ppm=state.peak_oxide_ppm,
                clean_streak=state.clean_streak,
                clean_required=state.clean_required,
                observed_at_ms=observed_ms,
            )
        state.last_reason_code = REASON_NORMAL
        return QuarantineDecision(
            hearth_id=state.hearth_id,
            epoch_version=rule.epoch_version,
            previous_status=previous_status,
            status=state.status,
            action="observe",
            reason_code=REASON_NORMAL,
            explanation=f"炉膛 {state.hearth_id} 本批无样本且处于正常状态，无需隔离动作。",
            oxide_ppm=None,
            peak_oxide_ppm=state.peak_oxide_ppm,
            clean_streak=state.clean_streak,
            clean_required=state.clean_required,
            observed_at_ms=observed_ms,
        )


# Descriptive alias for callers that name the component as a service.
HearthQuarantineService = HearthQuarantineManager
