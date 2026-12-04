"""M8 争议裁定补正受理模块的数据契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class EvidenceSegment:
    """补正材料中已具备调税依据的确认时段（统一规整为半开日区间 [start, end)）。"""

    start: str
    end: str
    declared_interval_mode: str
    approved_rate: float | None
    evidence_ref: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "interval_mode": "half_open",
            "declared_interval_mode": self.declared_interval_mode,
            "approved_rate": self.approved_rate,
            "evidence_ref": self.evidence_ref,
        }


@dataclass(frozen=True)
class RateActivationSegment:
    """经受理裁定后可先启用新税率的生效时段及其核准依据。"""

    start: str
    end: str
    approved_rate: float
    fallback_ruling_id: str | None
    basis_note: str
    evidence_ref: str
    acceptance_round: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "interval_mode": "half_open",
            "approved_rate": self.approved_rate,
            "fallback_ruling_id": self.fallback_ruling_id,
            "basis_note": self.basis_note,
            "evidence_ref": self.evidence_ref,
            "acceptance_round": self.acceptance_round,
        }


@dataclass(frozen=True)
class HeldSegment:
    """同号修订窗内仍缺调税依据、不得启用新税率的挂起时段。"""

    start: str
    end: str
    hold_reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "interval_mode": "half_open",
            "hold_reason": self.hold_reason,
        }


@dataclass(frozen=True)
class CorrectionVerdict:
    """一次补正受理的完整结论（重试时原样返回，不产生新一轮验收）。"""

    correction_id: str
    ruling_id: str
    hs_code: str
    ticket_id: str
    operator: str
    reason: str
    status: str
    decision_note: str
    acceptance_round: int
    request_hash: str
    idempotent_replay: bool
    evidence_segments: tuple[EvidenceSegment, ...]
    activations: tuple[RateActivationSegment, ...]
    held_segments: tuple[HeldSegment, ...] = field(default_factory=tuple)
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "correction_id": self.correction_id,
            "ruling_id": self.ruling_id,
            "hs_code": self.hs_code,
            "ticket_id": self.ticket_id,
            "operator": self.operator,
            "reason": self.reason,
            "status": self.status,
            "decision_note": self.decision_note,
            "acceptance_round": self.acceptance_round,
            "request_hash": self.request_hash,
            "idempotent_replay": self.idempotent_replay,
            "evidence_segments": [item.to_dict() for item in self.evidence_segments],
            "activations": [item.to_dict() for item in self.activations],
            "held_segments": [item.to_dict() for item in self.held_segments],
            "created_at": self.created_at,
        }
