"""M8 争议裁定补正受理服务。

职责：
- 在税则增量包接入期间受理争议裁定补正，产出带依据的分段税率激活台账；
- 同一补正（correction_id 或请求体哈希）重试不重复验收，直接返回原结论；
- 维护单调递增的受理轮次 acceptance_round，供索引发布保证候选与税率来自同一轮验收；
- 同号修订生效期交叠时，仅对已确认依据的日期启用新税率，其余日期挂起并回退旧裁定。
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, timedelta
from typing import Any, Iterable, Sequence

from customs_hs_bulletin.hs_revision_vault.contracts import StoredTariffRuling
from customs_hs_bulletin.ruling_correction_mgr.contracts import (
    CorrectionVerdict,
    EvidenceSegment,
    HeldSegment,
    RateActivationSegment,
)
from customs_hs_bulletin.tariff_db import TariffSqliteGateway, utc_now_iso

_DATE_FMT = "%Y-%m-%d"


def _d(text: str) -> date:
    return date.fromisoformat(text)


def _s(value: date) -> str:
    return value.isoformat()


def canonical_request_hash(payload: dict[str, Any]) -> str:
    """对补正请求体计算确定性哈希，用于跨进程重试识别。"""
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def normalize_evidence_segment(raw: dict[str, Any]) -> EvidenceSegment:
    """将单条证据时段规整为统一的半开日区间 [start, end)。"""
    start_text = str(raw.get("start") or "").strip()
    end_text = str(raw.get("end") or "").strip()
    mode = str(raw.get("interval_mode") or "half_open").strip()
    if mode not in {"half_open", "closed"}:
        raise ValueError(f"UNSUPPORTED_INTERVAL_MODE:{mode}")
    start = _d(start_text)
    end = _d(end_text)
    if start > end:
        raise ValueError(f"INVALID_EVIDENCE_SPAN:{start_text}>{end_text}")
    if mode == "closed":
        # 闭区间 [start, end] 转换为半开 [start, end+1day)，允许 start == end 的单日证据
        end = end + timedelta(days=1)
    elif start == end:
        raise ValueError(f"INVALID_EVIDENCE_SPAN:{start_text}>={end_text}")
    rate_raw = raw.get("approved_rate")
    approved_rate = float(rate_raw) if rate_raw is not None else None
    if approved_rate is not None and (approved_rate < 0.0 or approved_rate > 250.0):
        raise ValueError(f"APPROVED_RATE_OUT_OF_RANGE:{approved_rate}")
    return EvidenceSegment(
        start=_s(start),
        end=_s(end),
        declared_interval_mode=mode,
        approved_rate=approved_rate,
        evidence_ref=str(raw.get("evidence_ref") or "UNSPECIFIED_EVIDENCE"),
    )


def _intersect_half_open(
    seg_start: date,
    seg_end: date,
    win_start: date,
    win_end: date,
) -> tuple[date, date] | None:
    """求两个半开区间 [a,b) 的交集。"""
    lo = max(seg_start, win_start)
    hi = min(seg_end, win_end)
    return (lo, hi) if lo < hi else None


def _subtract_segments(
    window: tuple[date, date],
    covered: Sequence[tuple[date, date]],
) -> list[tuple[date, date]]:
    """从半开窗口 window 中扣除 covered 段，返回剩余互不相交的半开段。"""
    win_start, win_end = window
    cuts = sorted((max(s, win_start), min(e, win_end)) for s, e in covered if max(s, win_start) < min(e, win_end))
    remaining: list[tuple[date, date]] = []
    cursor = win_start
    for seg_start, seg_end in cuts:
        if seg_start > cursor:
            remaining.append((cursor, seg_start))
        if seg_end > cursor:
            cursor = seg_end
    if cursor < win_end:
        remaining.append((cursor, win_end))
    return remaining


def merge_adjacent_segments(segments: Sequence[tuple[date, date]]) -> list[tuple[date, date]]:
    """合并相邻或相交的半开区间。"""
    if not segments:
        return []
    ordered = sorted(segments)
    merged: list[tuple[date, date]] = [ordered[0]]
    for seg_start, seg_end in ordered[1:]:
        last_start, last_end = merged[-1]
        if seg_start <= last_end:
            merged[-1] = (last_start, max(last_end, seg_end))
        else:
            merged.append((seg_start, seg_end))
    return merged


class CorrectionAcceptanceManager:
    """争议裁定补正受理、分段激活裁定与同轮验收轮次管理。"""

    def __init__(self, gateway: TariffSqliteGateway) -> None:
        self.gateway = gateway

    # ------------------------------------------------------------------ 轮次
    def current_acceptance_round(self) -> int:
        """返回当前最新受理轮次（尚无补正时为 0）。"""
        row = self.gateway.fetch_one("SELECT COALESCE(MAX(acceptance_round), 0) AS max_round FROM correction_cases")
        return int(row["max_round"]) if row else 0

    # ------------------------------------------------------------- 补正受理
    def accept_correction(
        self,
        request: dict[str, Any],
        ruling: StoredTariffRuling,
        fallback_ruling: StoredTariffRuling | None = None,
    ) -> CorrectionVerdict:
        """受理一笔争议裁定补正并裁定可先启用新税率的时段。

        幂等保证：相同 correction_id（或相同请求体哈希）的重试直接返回首次结论，
        不重复验收、不递增轮次、不重复写台账。
        """
        correction_id = str(request.get("correction_id") or "").strip()
        if not correction_id:
            raise ValueError("CORRECTION_ID_REQUIRED")
        ticket_id = str(request.get("ticket_id") or "").strip()
        if not ticket_id:
            raise ValueError("CORRECTION_TICKET_ID_REQUIRED")
        reason = str(request.get("reason") or "").strip()
        if not reason:
            raise ValueError("CORRECTION_REASON_REQUIRED")
        operator = str(request.get("operator") or "api_reviewer").strip()
        raw_segments = request.get("evidence_segments")
        if not isinstance(raw_segments, list) or not raw_segments:
            raise ValueError("EVIDENCE_SEGMENTS_REQUIRED")

        evidence = tuple(normalize_evidence_segment(item) for item in raw_segments)
        request_hash = canonical_request_hash(request)

        # 1) 幂等回放：同 correction_id 的重试原样返回首次结论
        existing = self.gateway.fetch_one(
            "SELECT * FROM correction_cases WHERE correction_id = ?",
            (correction_id,),
        )
        if existing is not None:
            if str(existing["request_hash"]) != request_hash:
                raise ValueError(
                    f"CORRECTION_ID_HASH_CONFLICT:{correction_id}"
                )
            return self._row_to_verdict(existing, idempotent_replay=True)

        if ruling.status not in {"pending_review", "active"}:
            raise ValueError(
                f"RULING_NOT_CORRECTABLE:{ruling.ruling_id}:{ruling.status}"
            )

        win_start = _d(ruling.effective_from)
        win_end = _d(ruling.effective_to)
        fallback_id = fallback_ruling.ruling_id if fallback_ruling is not None else None
        now_ts = utc_now_iso()

        # 2) 证据段与裁定生效窗求交：仅窗口内、且带明确核准税率的日期可激活新税率
        activation_pairs: list[tuple[date, date, EvidenceSegment]] = []
        for seg in evidence:
            if seg.approved_rate is None:
                continue
            hit = _intersect_half_open(_d(seg.start), _d(seg.end), win_start, win_end)
            if hit is not None:
                activation_pairs.append((hit[0], hit[1], seg))

        activation_spans = merge_adjacent_segments([(s, e) for s, e, _ in activation_pairs])
        next_round = self.current_acceptance_round() + 1

        activations: list[RateActivationSegment] = []
        for seg_start, seg_end in activation_spans:
            # 同一合并段内若存在多条证据，取生效日期最新的证据作为该段依据
            supporting = [
                item
                for item in activation_pairs
                if item[0] < seg_end and item[1] > seg_start and item[2].approved_rate is not None
            ]
            chosen = max(supporting, key=lambda item: item[0])[2]
            activations.append(
                RateActivationSegment(
                    start=_s(seg_start),
                    end=_s(seg_end),
                    approved_rate=float(chosen.approved_rate),
                    fallback_ruling_id=fallback_id,
                    basis_note=(
                        f"补正 {correction_id} 已确认该时段调税依据，先启用核准税率 "
                        f"{float(chosen.approved_rate):.4f}%（依据 {chosen.evidence_ref}）"
                    ),
                    evidence_ref=chosen.evidence_ref,
                    acceptance_round=next_round,
                )
            )

        held_pairs = _subtract_segments((win_start, win_end), activation_spans)
        held_segments = tuple(
            HeldSegment(
                start=_s(seg_start),
                end=_s(seg_end),
                hold_reason=(
                    "该时段缺少已确认调税依据，维持旧裁定税率；"
                    + (f"回退裁定 {fallback_id}" if fallback_id else "无可用旧裁定时不启用新税率")
                ),
            )
            for seg_start, seg_end in held_pairs
        )

        if activations:
            status = "accepted_partial" if held_segments else "accepted_full"
            decision_note = (
                f"受理轮次 R{next_round}：在裁定窗 [{ruling.effective_from}, {ruling.effective_to}) 内"
                f"激活 {len(activations)} 段新税率，挂起 {len(held_segments)} 段待补依据"
            )
        else:
            status = "rejected_no_basis"
            decision_note = (
                f"受理轮次 R{next_round}：证据时段与裁定窗无带核准税率的交集，"
                "整段挂起，不启用新税率"
            )

        verdict = CorrectionVerdict(
            correction_id=correction_id,
            ruling_id=ruling.ruling_id,
            hs_code=ruling.hs_code,
            ticket_id=ticket_id,
            operator=operator,
            reason=reason,
            status=status,
            decision_note=decision_note,
            acceptance_round=next_round if activations else 0,
            request_hash=request_hash,
            idempotent_replay=False,
            evidence_segments=evidence,
            activations=tuple(activations),
            held_segments=held_segments,
            created_at=now_ts,
        )

        # 3) 单事务落库补正案件与分段税率台账，并推进待核裁定状态
        with self.gateway.transaction() as conn:
            conn.execute(
                """
                INSERT INTO correction_cases
                (correction_id, ruling_id, hs_code, ticket_id, operator, reason, status,
                 decision_note, acceptance_round, request_hash, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    correction_id,
                    ruling.ruling_id,
                    ruling.hs_code,
                    ticket_id,
                    operator,
                    reason,
                    status,
                    decision_note,
                    verdict.acceptance_round,
                    request_hash,
                    json.dumps(verdict.to_dict(), ensure_ascii=False),
                    now_ts,
                ),
            )
            for seg in activations:
                conn.execute(
                    """
                    INSERT INTO rate_activation_ledger
                    (correction_id, ruling_id, hs_code, segment_start, segment_end,
                     approved_rate, fallback_ruling_id, basis_note, evidence_ref,
                     acceptance_round, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        correction_id,
                        ruling.ruling_id,
                        ruling.hs_code,
                        seg.start,
                        seg.end,
                        seg.approved_rate,
                        seg.fallback_ruling_id,
                        seg.basis_note,
                        seg.evidence_ref,
                        seg.acceptance_round,
                        now_ts,
                    ),
                )
            if activations and ruling.status == "pending_review":
                conn.execute(
                    "UPDATE tariff_rulings SET status = 'active' WHERE ruling_id = ?",
                    (ruling.ruling_id,),
                )
        return verdict

    # ------------------------------------------------------------- 查询接口
    def get_verdict(self, correction_id: str) -> CorrectionVerdict | None:
        row = self.gateway.fetch_one(
            "SELECT * FROM correction_cases WHERE correction_id = ?",
            (correction_id,),
        )
        return self._row_to_verdict(row, idempotent_replay=False) if row is not None else None

    def list_verdicts(self, ruling_id: str | None = None) -> list[CorrectionVerdict]:
        if ruling_id is not None:
            rows = self.gateway.fetch_all(
                "SELECT * FROM correction_cases WHERE ruling_id = ? ORDER BY acceptance_round ASC",
                (ruling_id,),
            )
        else:
            rows = self.gateway.fetch_all(
                "SELECT * FROM correction_cases ORDER BY acceptance_round ASC, correction_id ASC"
            )
        return [self._row_to_verdict(row, idempotent_replay=False) for row in rows]

    def effective_rate_on(
        self,
        ruling_id: str,
        as_of_date: str,
        max_round: int | None = None,
    ) -> dict[str, Any] | None:
        """返回某裁定在指定日期、不晚于 max_round 轮次的核准税率与依据；无激活记录返回 None。"""
        sql = (
            "SELECT * FROM rate_activation_ledger "
            "WHERE ruling_id = ? AND segment_start <= ? AND segment_end > ?"
        )
        params: list[Any] = [ruling_id, as_of_date, as_of_date]
        if max_round is not None:
            sql += " AND acceptance_round <= ?"
            params.append(int(max_round))
        sql += " ORDER BY acceptance_round DESC, segment_start DESC LIMIT 1"
        row = self.gateway.fetch_one(sql, tuple(params))
        if row is None:
            return None
        return {
            "approved_rate": float(row["approved_rate"]),
            "correction_id": str(row["correction_id"]),
            "fallback_ruling_id": (
                str(row["fallback_ruling_id"]) if row["fallback_ruling_id"] is not None else None
            ),
            "basis_note": str(row["basis_note"]),
            "evidence_ref": str(row["evidence_ref"]),
            "acceptance_round": int(row["acceptance_round"]),
            "segment_start": str(row["segment_start"]),
            "segment_end": str(row["segment_end"]),
        }

    def suppression_map(self, hs_code: str, as_of_date: str, max_round: int | None = None) -> dict[str, str]:
        """返回某 HS 编码在指定日期、不晚于 max_round 轮次应被压制的旧裁定映射。

        同一 HS 编码同号修订生效期交叠时，仅在补正激活时段当日压制旧裁定，
        挂起日期旧裁定仍作为 fallback 正常出候选，防止同税号双候选取到不确定版本。
        """
        sql = (
            "SELECT DISTINCT fallback_ruling_id, ruling_id FROM rate_activation_ledger "
            "WHERE hs_code = ? AND fallback_ruling_id IS NOT NULL "
            "AND segment_start <= ? AND segment_end > ?"
        )
        params: list[Any] = [hs_code, as_of_date, as_of_date]
        if max_round is not None:
            sql += " AND acceptance_round <= ?"
            params.append(int(max_round))
        rows = self.gateway.fetch_all(sql, tuple(params))
        return {str(row["fallback_ruling_id"]): str(row["ruling_id"]) for row in rows}

    def activation_plan(self, ruling_id: str, max_round: int | None = None) -> dict[str, Any]:
        """汇总某裁定截至指定轮次的可启用时段与挂起时段，供换税日决策。"""
        sql = (
            "SELECT * FROM rate_activation_ledger WHERE ruling_id = ?"
        )
        params: list[Any] = [ruling_id]
        if max_round is not None:
            sql += " AND acceptance_round <= ?"
            params.append(int(max_round))
        sql += " ORDER BY segment_start ASC"
        rows = self.gateway.fetch_all(sql, tuple(params))
        return {
            "ruling_id": ruling_id,
            "as_of_round": max_round if max_round is not None else self.current_acceptance_round(),
            "activations": [
                {
                    "start": str(row["segment_start"]),
                    "end": str(row["segment_end"]),
                    "approved_rate": float(row["approved_rate"]),
                    "fallback_ruling_id": (
                        str(row["fallback_ruling_id"]) if row["fallback_ruling_id"] is not None else None
                    ),
                    "basis_note": str(row["basis_note"]),
                    "evidence_ref": str(row["evidence_ref"]),
                    "acceptance_round": int(row["acceptance_round"]),
                }
                for row in rows
            ],
        }

    def _row_to_verdict(self, row: dict[str, Any], idempotent_replay: bool) -> CorrectionVerdict:
        payload = json.loads(str(row["payload_json"]))
        evidence = tuple(
            EvidenceSegment(
                start=str(item["start"]),
                end=str(item["end"]),
                declared_interval_mode=str(item["declared_interval_mode"]),
                approved_rate=(float(item["approved_rate"]) if item.get("approved_rate") is not None else None),
                evidence_ref=str(item["evidence_ref"]),
            )
            for item in payload.get("evidence_segments", [])
        )
        activations = tuple(
            RateActivationSegment(
                start=str(item["start"]),
                end=str(item["end"]),
                approved_rate=float(item["approved_rate"]),
                fallback_ruling_id=item.get("fallback_ruling_id"),
                basis_note=str(item["basis_note"]),
                evidence_ref=str(item["evidence_ref"]),
                acceptance_round=int(item["acceptance_round"]),
            )
            for item in payload.get("activations", [])
        )
        held = tuple(
            HeldSegment(
                start=str(item["start"]),
                end=str(item["end"]),
                hold_reason=str(item["hold_reason"]),
            )
            for item in payload.get("held_segments", [])
        )
        return CorrectionVerdict(
            correction_id=str(row["correction_id"]),
            ruling_id=str(row["ruling_id"]),
            hs_code=str(row["hs_code"]),
            ticket_id=str(row["ticket_id"]),
            operator=str(row["operator"]),
            reason=str(row["reason"]),
            status=str(row["status"]),
            decision_note=str(row["decision_note"]),
            acceptance_round=int(row["acceptance_round"]),
            request_hash=str(row["request_hash"]),
            idempotent_replay=idempotent_replay,
            evidence_segments=evidence,
            activations=activations,
            held_segments=held,
            created_at=str(row["created_at"]),
        )
