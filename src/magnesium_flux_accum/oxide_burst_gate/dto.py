"""Data transfer objects for oxide inclusion burst detection and hearth isolation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# Quarantine lifecycle statuses.
QUARANTINE_ACTIVE = "ACTIVE"
QUARANTINE_QUARANTINED = "QUARANTINED"

# Stable machine-readable decision reason codes.
REASON_NORMAL = "within_limit_normal"
REASON_ALERT_ISOLATED = "oxide_limit_exceeded_isolate"
REASON_ALERT_REAFFIRMED = "oxide_spike_reaffirmed_hold"
REASON_CLEAN_PROGRESS = "clean_confirmation_progress"
REASON_RECOVERY_BAND_HOLD = "recovery_band_reading_continue_isolation"
REASON_RELEASED = "clean_confirmation_complete_release"
REASON_HEARTH_ABSENT = "hearth_sample_missing_hold"
REASON_EMPTY_BATCH = "empty_or_purge_batch_no_evidence"
REASON_NO_EVIDENCE = "no_active_evidence"


@dataclass(frozen=True)
class HearthOxideStatus:
    """Aggregated oxide inclusion severity and isolation decision for one hearth."""

    hearth_id: str
    sample_count: int
    peak_oxide_ppm: float
    mean_oxide_ppm: float
    risk_score: float
    attention_weight: float
    isolated: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize hearth oxide status to JSON-compatible dict."""
        return {
            "hearth_id": self.hearth_id,
            "sample_count": self.sample_count,
            "peak_oxide_ppm": self.peak_oxide_ppm,
            "mean_oxide_ppm": self.mean_oxide_ppm,
            "risk_score": self.risk_score,
            "attention_weight": self.attention_weight,
            "isolated": self.isolated,
        }


@dataclass(frozen=True)
class OxideGateVerdict:
    """Batch-level oxide inclusion verdict tied to the active refining epoch rule."""

    epoch_version: int
    oxide_alert_ceiling: float
    burst_detected: bool
    max_oxide_ppm: float
    sample_weights: dict[str, float]
    hearth_attention_weights: dict[str, float]
    hearth_statuses: tuple[HearthOxideStatus, ...]
    isolated_hearths: tuple[str, ...]
    adaptive_decay_hint: float = 1.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize verdict to JSON-compatible dict."""
        return {
            "epoch_version": self.epoch_version,
            "oxide_alert_ceiling": self.oxide_alert_ceiling,
            "burst_detected": self.burst_detected,
            "max_oxide_ppm": self.max_oxide_ppm,
            "hearth_attention_weights": dict(self.hearth_attention_weights),
            "isolated_hearths": list(self.isolated_hearths),
            "hearth_statuses": [h.to_dict() for h in self.hearth_statuses],
            "adaptive_decay_hint": self.adaptive_decay_hint,
        }


@dataclass
class HearthQuarantineState:
    """Durable per-hearth quarantine lifecycle state for one refining epoch.

    The state is a small fixed-size sufficient record: it never stores raw
    samples, so tracking any number of hearths stays O(hearths) in memory.
    """

    hearth_id: str
    epoch_version: int
    status: str = QUARANTINE_ACTIVE
    alert_ceiling: float = 45.0
    recovery_ceiling: float = 40.5
    clean_required: int = 2
    first_alert_at_ms: int | None = None
    last_alert_at_ms: int | None = None
    last_sample_at_ms: int | None = None
    last_oxide_ppm: float | None = None
    peak_oxide_ppm: float = 0.0
    alert_sample_count: int = 0
    clean_streak: int = 0
    release_count: int = 0
    last_reason_code: str = REASON_NO_EVIDENCE
    updated_at_ms: int = 0

    @property
    def quarantined(self) -> bool:
        """Return True while the hearth is excluded from ratio aggregation."""
        return self.status == QUARANTINE_QUARANTINED

    def to_dict(self) -> dict[str, Any]:
        """Serialize state to a JSON-compatible dictionary."""
        return {
            "hearth_id": self.hearth_id,
            "epoch_version": self.epoch_version,
            "status": self.status,
            "isolated": self.quarantined,
            "alert_ceiling": self.alert_ceiling,
            "recovery_ceiling": self.recovery_ceiling,
            "clean_required": self.clean_required,
            "clean_streak": self.clean_streak,
            "clean_confirmation_progress": min(self.clean_streak, self.clean_required),
            "first_alert_at_ms": self.first_alert_at_ms,
            "last_alert_at_ms": self.last_alert_at_ms,
            "last_sample_at_ms": self.last_sample_at_ms,
            "last_oxide_ppm": self.last_oxide_ppm,
            "peak_oxide_ppm": self.peak_oxide_ppm,
            "alert_sample_count": self.alert_sample_count,
            "release_count": self.release_count,
            "last_reason_code": self.last_reason_code,
            "updated_at_ms": self.updated_at_ms,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> HearthQuarantineState:
        """Rebuild a state record from a persisted JSON dictionary."""
        return cls(
            hearth_id=str(payload["hearth_id"]),
            epoch_version=int(payload["epoch_version"]),
            status=str(payload.get("status", QUARANTINE_ACTIVE)),
            alert_ceiling=float(payload.get("alert_ceiling", 45.0)),
            recovery_ceiling=float(payload.get("recovery_ceiling", 40.5)),
            clean_required=int(payload.get("clean_required", 2)),
            first_alert_at_ms=payload.get("first_alert_at_ms"),
            last_alert_at_ms=payload.get("last_alert_at_ms"),
            last_sample_at_ms=payload.get("last_sample_at_ms"),
            last_oxide_ppm=payload.get("last_oxide_ppm"),
            peak_oxide_ppm=float(payload.get("peak_oxide_ppm", 0.0)),
            alert_sample_count=int(payload.get("alert_sample_count", 0)),
            clean_streak=int(payload.get("clean_streak", 0)),
            release_count=int(payload.get("release_count", 0)),
            last_reason_code=str(payload.get("last_reason_code", REASON_NO_EVIDENCE)),
            updated_at_ms=int(payload.get("updated_at_ms", 0)),
        )


@dataclass(frozen=True)
class QuarantineDecision:
    """One auditable per-hearth decision explaining isolate/hold/release."""

    hearth_id: str
    epoch_version: int
    previous_status: str
    status: str
    action: str
    reason_code: str
    explanation: str
    oxide_ppm: float | None
    peak_oxide_ppm: float
    clean_streak: int
    clean_required: int
    observed_at_ms: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize decision to a JSON-compatible dictionary."""
        return {
            "hearth_id": self.hearth_id,
            "epoch_version": self.epoch_version,
            "previous_status": self.previous_status,
            "status": self.status,
            "action": self.action,
            "reason_code": self.reason_code,
            "explanation": self.explanation,
            "oxide_ppm": self.oxide_ppm,
            "peak_oxide_ppm": self.peak_oxide_ppm,
            "clean_streak": self.clean_streak,
            "clean_required": self.clean_required,
            "observed_at_ms": self.observed_at_ms,
        }


@dataclass(frozen=True)
class QuarantineReport:
    """Result of applying one batch to the persistent quarantine lifecycle."""

    epoch_version: int
    alert_ceiling: float
    recovery_ceiling: float
    clean_required: int
    effective_isolated_hearths: tuple[str, ...]
    newly_isolated: tuple[str, ...]
    released: tuple[str, ...]
    evidence_sample_count: int
    decisions: tuple[QuarantineDecision, ...] = field(default_factory=tuple)
    states: tuple[HearthQuarantineState, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the report embedded in a batch receipt or state view."""
        return {
            "epoch_version": self.epoch_version,
            "alert_ceiling": self.alert_ceiling,
            "recovery_ceiling": self.recovery_ceiling,
            "clean_required": self.clean_required,
            "alarm_active": bool(self.effective_isolated_hearths),
            "effective_isolated_hearths": list(self.effective_isolated_hearths),
            "newly_isolated": list(self.newly_isolated),
            "released": list(self.released),
            "evidence_sample_count": self.evidence_sample_count,
            "decisions": [d.to_dict() for d in self.decisions],
            "hearth_states": [s.to_dict() for s in self.states],
        }
