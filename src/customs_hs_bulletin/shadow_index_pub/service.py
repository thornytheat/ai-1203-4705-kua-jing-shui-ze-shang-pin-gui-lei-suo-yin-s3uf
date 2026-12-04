"""M3 双版本影子索引发布服务：防未来穿越 IDF 计算与配置/世代变更缓存失效。"""

from __future__ import annotations

import hashlib
import json
import math
from collections import Counter, defaultdict
from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:
    from customs_hs_bulletin.ruling_correction_mgr.service import CorrectionAcceptanceManager

from customs_hs_bulletin.hs_revision_vault.contracts import StoredTariffRuling
from customs_hs_bulletin.hs_revision_vault.service import (
    HsRevisionVaultService,
    is_effective_on,
)
from customs_hs_bulletin.shadow_index_pub.contracts import (
    IndexGenerationMeta,
    IndexedTariffDoc,
    ShadowIndexSnapshot,
)
from customs_hs_bulletin.tariff_db import TariffSqliteGateway, utc_now_iso
from customs_hs_bulletin.tariff_entry_ingest.service import tokenize_with_offsets


def compute_config_fingerprint(config: dict[str, Any]) -> str:
    """对排序与索引构建配置计算确定性 SHA-256 摘要，用于缓存失效判定。"""
    canonical = json.dumps(config, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def verify_stage_dag(stage_edges: dict[str, Iterable[str]]) -> list[str]:
    """校验多阶段索引构建依赖图无环并返回拓扑顺序，存在环则立即抛错。"""
    indegree: dict[str, int] = {node: 0 for node in stage_edges}
    adj: dict[str, list[str]] = defaultdict(list)
    for node, deps in stage_edges.items():
        for dep in deps:
            if dep not in indegree:
                indegree[dep] = 0
            adj[dep].append(node)
            indegree[node] += 1

    queue = sorted(node for node, deg in indegree.items() if deg == 0)
    order: list[str] = []
    while queue:
        cur = queue.pop(0)
        order.append(cur)
        for nxt in sorted(adj.get(cur, [])):
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)
        queue.sort()

    if len(order) != len(indegree):
        cycle_nodes = sorted(node for node, deg in indegree.items() if deg > 0)
        raise ValueError(f"INDEX_STAGE_CYCLE_DETECTED:{','.join(cycle_nodes)}")
    return order


class ShadowIndexPublisher:
    """管理 active/shadow 双版本索引世代、严格历史 IDF 计算与缓存失效。"""

    DEFAULT_STAGE_DAG: dict[str, tuple[str, ...]] = {
        "filter_effective": (),
        "tokenize_corpus": ("filter_effective",),
        "compute_idf": ("tokenize_corpus",),
        "build_postings": ("compute_idf",),
    }

    def __init__(
        self,
        gateway: TariffSqliteGateway,
        vault: HsRevisionVaultService,
        correction_manager: "CorrectionAcceptanceManager | None" = None,
    ) -> None:
        self.gateway = gateway
        self.vault = vault
        self.correction_manager = correction_manager
        self._cache: dict[str, ShadowIndexSnapshot] = {}
        self._build_counter = 0

    def _row_to_meta(self, row: dict[str, Any]) -> IndexGenerationMeta:
        return IndexGenerationMeta(
            generation_id=int(row["generation_id"]),
            role=str(row["role"]),
            parent_generation=int(row["parent_generation"]) if row["parent_generation"] is not None else None,
            as_of_date=str(row["as_of_date"]),
            config_fingerprint=str(row["config_fingerprint"]),
            ruling_ids=tuple(json.loads(str(row["ruling_ids_json"]))),
            revoked_ids=tuple(json.loads(str(row["revoked_ids_json"]))),
            status=str(row["status"]),
            note=str(row["note"]),
            created_at=str(row["created_at"]),
            acceptance_round=int(row.get("acceptance_round", 0) or 0),
        )

    def invalidate_cache(self, reason: str = "") -> int:
        """清空内存索引快照缓存，返回清除条目数。"""
        cleared = len(self._cache)
        self._cache.clear()
        return cleared

    @property
    def build_counter(self) -> int:
        """返回真实触发索引重建的次数（用于核验缓存命中与失效行为）。"""
        return self._build_counter

    def _select_eligible_rulings(
        self,
        pool: list[StoredTariffRuling],
        as_of_date: str,
        revoked_set: set[str],
        acceptance_round: int,
    ) -> tuple[list[StoredTariffRuling], list[str], list[str], dict[str, dict[str, Any]]]:
        """按同一受理轮次筛选入索引裁定。

        - 待核裁定（pending_review）既不进入候选，也不参与 DF/IDF 统计；
        - 未来生效裁定按 as_of_date 隔离，防止时间穿越；
        - 已激活补正的同号旧裁定在激活时段被压制，避免同税号双候选；
        - 核准税率仅取 acceptance_round 不晚于本轮的台账记录，保证候选与税率同轮。

        返回值第四项为各裁定的税率依据映射（调用内局部对象，无跨请求共享状态）。
        """
        eligible: list[StoredTariffRuling] = []
        excluded_future: list[str] = []
        excluded_pending: list[str] = []
        rate_basis_map: dict[str, dict[str, Any]] = {}
        suppression: dict[str, str] = {}
        corrected_ruling_ids: set[str] = set()
        if self.correction_manager is not None:
            hs_codes = {r.hs_code for r in pool}
            for hs_code in hs_codes:
                suppression.update(
                    self.correction_manager.suppression_map(
                        hs_code,
                        as_of_date,
                        max_round=acceptance_round,
                    )
                )
            # 已存在任意激活台账的补正裁定：在其未覆盖（挂起）日期不得按申报税率出候选。
            # 集合同样按受理轮次封顶，保证旧世代重放不被后续补正污染。
            corrected_rows = self.gateway.fetch_all(
                "SELECT DISTINCT ruling_id FROM rate_activation_ledger WHERE acceptance_round <= ?",
                (acceptance_round,),
            )
            corrected_ruling_ids = {str(row["ruling_id"]) for row in corrected_rows}
        else:
            corrected_ruling_ids = set()

        for ruling in pool:
            if ruling.ruling_id in revoked_set or ruling.status == "revoked":
                continue
            if ruling.status == "pending_review":
                excluded_pending.append(ruling.ruling_id)
                continue
            if ruling.effective_from > as_of_date:
                # 严防未来时间特征穿越：未来生效裁定绝不参与历史 IDF 与倒排统计
                excluded_future.append(ruling.ruling_id)
                continue
            if not is_effective_on(
                ruling.effective_from,
                ruling.effective_to,
                as_of_date,
                ruling.interval_mode,
            ):
                continue
            if ruling.ruling_id in suppression:
                # 同号修订已在该日激活新税率：旧裁定退为 fallback，不进入候选
                continue
            ledger = None
            if self.correction_manager is not None:
                ledger = self.correction_manager.effective_rate_on(
                    ruling.ruling_id,
                    as_of_date,
                    max_round=acceptance_round,
                )
            if (
                self.correction_manager is not None
                and ledger is None
                and ruling.ruling_id in corrected_ruling_ids
            ):
                # 补正裁定在挂起日期无激活依据：不启用其申报税率，交由旧裁定 fallback
                continue
            effective_rate = ruling.mfn_rate
            rate_basis: dict[str, Any] = {
                "rate_source": "published_ruling",
                "ruling_id": ruling.ruling_id,
                "mfn_rate": ruling.mfn_rate,
                "basis_note": f"采用裁定 {ruling.ruling_id} 公告税率 {ruling.mfn_rate:.4f}%",
                "acceptance_round": acceptance_round,
            }
            if ledger is not None:
                effective_rate = float(ledger["approved_rate"])
                rate_basis = {
                    "rate_source": "correction_activation",
                    "ruling_id": ruling.ruling_id,
                    "correction_id": ledger["correction_id"],
                    "mfn_rate": effective_rate,
                    "declared_mfn_rate": ruling.mfn_rate,
                    "basis_note": ledger["basis_note"],
                    "evidence_ref": ledger["evidence_ref"],
                    "segment_start": ledger["segment_start"],
                    "segment_end": ledger["segment_end"],
                    "fallback_ruling_id": ledger["fallback_ruling_id"],
                    "acceptance_round": int(ledger["acceptance_round"]),
                }
            eligible.append(
                StoredTariffRuling(
                    ruling_id=ruling.ruling_id,
                    batch_id=ruling.batch_id,
                    hs_code=ruling.hs_code,
                    chapter=ruling.chapter,
                    goods_name=ruling.goods_name,
                    spec_notes=ruling.spec_notes,
                    mfn_rate=effective_rate,
                    effective_from=ruling.effective_from,
                    effective_to=ruling.effective_to,
                    interval_mode=ruling.interval_mode,
                    priority=ruling.priority,
                    status=ruling.status,
                )
            )
            # 依据随本次调用局部返回，避免实例级共享状态在并发发布时互相覆盖
            rate_basis_map[ruling.ruling_id] = rate_basis
        return eligible, sorted(excluded_future), sorted(excluded_pending), rate_basis_map

    def publish_generation(
        self,
        as_of_date: str,
        config: dict[str, Any],
        role: str = "active",
        note: str = "",
        explicit_ruling_ids: Iterable[str] | None = None,
        revoked_ids: Iterable[str] = (),
        parent_generation: int | None = None,
    ) -> ShadowIndexSnapshot:
        """基于截止日 as_of_date 仅纳入历史已生效裁定，生成新索引世代并落库。"""
        if role not in {"active", "shadow"}:
            raise ValueError(f"UNSUPPORTED_INDEX_ROLE:{role}")

        verify_stage_dag(self.DEFAULT_STAGE_DAG)
        config_fp = compute_config_fingerprint(config)
        revoked_set = set(revoked_ids)

        # 同轮验收：在事务开始前快照当前受理轮次，发布期间到达的补正不计入本世代，
        # 保证候选集合与其核准税率来自同一轮验收（网关锁串行化补正与发布）。
        acceptance_round = (
            self.correction_manager.current_acceptance_round()
            if self.correction_manager is not None
            else 0
        )

        if explicit_ruling_ids is not None:
            pool = self.vault.list_rulings(ruling_ids=explicit_ruling_ids)
        else:
            # 默认池含 active 与待核裁定；待核项由选择器隔离并登记，
            # overlap_flagged 等非活跃状态维持原语义不进入发布池
            pool = self.vault.list_rulings(status="active") + self.vault.list_rulings(
                status="pending_review"
            )

        eligible, excluded_future, excluded_pending, rate_basis_map = self._select_eligible_rulings(
            pool=pool,
            as_of_date=as_of_date,
            revoked_set=revoked_set,
            acceptance_round=acceptance_round,
        )

        eligible_ids = tuple(sorted(r.ruling_id for r in eligible))
        revoked_tuple = tuple(sorted(revoked_set))
        now_ts = utc_now_iso()

        with self.gateway.transaction() as conn:
            if role == "active":
                conn.execute("UPDATE index_generations SET status = 'archived' WHERE role = 'active' AND status = 'current'")
            else:
                conn.execute("UPDATE index_generations SET status = 'archived' WHERE role = 'shadow' AND status = 'current'")
            cur = conn.execute(
                """
                INSERT INTO index_generations
                (role, parent_generation, as_of_date, config_fingerprint, ruling_ids_json,
                 revoked_ids_json, status, note, created_at, acceptance_round)
                VALUES (?, ?, ?, ?, ?, ?, 'current', ?, ?, ?)
                """,
                (
                    role,
                    parent_generation,
                    as_of_date,
                    config_fp,
                    json.dumps(list(eligible_ids), ensure_ascii=False),
                    json.dumps(list(revoked_tuple), ensure_ascii=False),
                    note,
                    now_ts,
                    acceptance_round,
                ),
            )
            gen_id = int(cur.lastrowid)

        meta = IndexGenerationMeta(
            generation_id=gen_id,
            role=role,
            parent_generation=parent_generation,
            as_of_date=as_of_date,
            config_fingerprint=config_fp,
            ruling_ids=eligible_ids,
            revoked_ids=revoked_tuple,
            status="current",
            note=note,
            created_at=now_ts,
            acceptance_round=acceptance_round,
        )
        # 新世代落库后主动清理陈旧缓存
        self.invalidate_cache(reason=f"publish:{role}:{gen_id}")
        return self._materialize_snapshot(
            meta,
            eligible,
            tuple(sorted(excluded_future)),
            config,
            excluded_pending_ids=tuple(excluded_pending),
            rate_basis_map=rate_basis_map,
        )

    def promote_shadow_to_active(
        self,
        shadow_generation_id: int,
        config: dict[str, Any],
        note: str = "promote shadow generation",
    ) -> ShadowIndexSnapshot:
        """将已校验通过的影子世代提升为新的正式生效世代（世代号单调递增）。"""
        shadow_meta = self.get_generation_meta(shadow_generation_id)
        if shadow_meta is None:
            raise ValueError(f"GENERATION_NOT_FOUND:{shadow_generation_id}")
        return self.publish_generation(
            as_of_date=shadow_meta.as_of_date,
            config=config,
            role="active",
            note=note,
            explicit_ruling_ids=shadow_meta.ruling_ids,
            revoked_ids=shadow_meta.revoked_ids,
            parent_generation=shadow_meta.generation_id,
        )

    def load_snapshot(
        self,
        config: dict[str, Any],
        role: str = "active",
        generation_id: int | None = None,
    ) -> ShadowIndexSnapshot:
        """读取指定世代或当前角色的索引快照，配置或世代变化时自动失效重建。"""
        if generation_id is not None:
            meta = self.get_generation_meta(generation_id)
        else:
            meta = self.get_current_meta(role)
        if meta is None:
            raise ValueError(f"NO_PUBLISHED_GENERATION:{role if generation_id is None else generation_id}")

        runtime_fp = compute_config_fingerprint(config)
        cache_key = f"gen:{meta.generation_id}|fp:{runtime_fp}|date:{meta.as_of_date}"
        cached = self._cache.get(cache_key)
        if cached is not None:
            return ShadowIndexSnapshot(
                meta=cached.meta,
                cache_key=cached.cache_key,
                documents=cached.documents,
                postings=cached.postings,
                idf_table=cached.idf_table,
                avg_doc_length=cached.avg_doc_length,
                excluded_future_ids=cached.excluded_future_ids,
                cache_hit=True,
            )

        # 若配置指纹发生变动，清掉同世代旧配置缓存防止陈旧复用
        stale_keys = [k for k in self._cache if k.startswith(f"gen:{meta.generation_id}|") and k != cache_key]
        for stale in stale_keys:
            self._cache.pop(stale, None)

        rulings = self.vault.list_rulings(ruling_ids=meta.ruling_ids)
        # 重放必须复刻该世代的同轮验收：台账只取不晚于世代受理轮次的记录
        eligible, _, excluded_pending, rate_basis_map = self._select_eligible_rulings(
            pool=rulings,
            as_of_date=meta.as_of_date,
            revoked_set=set(meta.revoked_ids),
            acceptance_round=meta.acceptance_round,
        )
        # 记录同期库内未生效的未来裁定编号，方便审计核对
        all_active = self.vault.list_rulings(status="active")
        excluded_future = tuple(sorted(r.ruling_id for r in all_active if r.effective_from > meta.as_of_date))
        return self._materialize_snapshot(
            meta,
            eligible,
            excluded_future,
            config,
            excluded_pending_ids=tuple(excluded_pending),
            rate_basis_map=rate_basis_map,
        )

    def _materialize_snapshot(
        self,
        meta: IndexGenerationMeta,
        rulings: list[StoredTariffRuling],
        excluded_future_ids: tuple[str, ...],
        config: dict[str, Any],
        excluded_pending_ids: tuple[str, ...] = (),
        rate_basis_map: dict[str, dict[str, Any]] | None = None,
    ) -> ShadowIndexSnapshot:
        runtime_fp = compute_config_fingerprint(config)
        title_boost = float(config.get("title_boost", 2.0))
        title_weight_int = max(1, int(round(title_boost)))
        docs: list[IndexedTariffDoc] = []
        postings_map: dict[str, list[tuple[str, int]]] = defaultdict(list)
        doc_freq: Counter[str] = Counter()
        total_len = 0

        for ruling in sorted(rulings, key=lambda item: (item.hs_code, item.ruling_id)):
            name_spans = tokenize_with_offsets(ruling.goods_name, "goods_name")
            spec_spans = tokenize_with_offsets(ruling.spec_notes, "spec_notes")
            tf: Counter[str] = Counter()
            title_terms = tuple(span.token for span in name_spans)
            for tok in title_terms:
                tf[tok] += title_weight_int
            for span in spec_spans:
                tf[span.token] += 1
            tf[f"hs:{ruling.hs_code}"] += 2
            tf[f"ch:{ruling.chapter}"] += 1

            doc_len = sum(tf.values())
            total_len += doc_len
            rate_basis = (rate_basis_map or {}).get(
                ruling.ruling_id,
                {
                    "rate_source": "published_ruling",
                    "ruling_id": ruling.ruling_id,
                    "mfn_rate": ruling.mfn_rate,
                    "basis_note": f"采用裁定 {ruling.ruling_id} 公告税率 {ruling.mfn_rate:.4f}%",
                    "acceptance_round": meta.acceptance_round,
                },
            )
            docs.append(
                IndexedTariffDoc(
                    ruling_id=ruling.ruling_id,
                    hs_code=ruling.hs_code,
                    chapter=ruling.chapter,
                    goods_name=ruling.goods_name,
                    spec_notes=ruling.spec_notes,
                    mfn_rate=ruling.mfn_rate,
                    effective_from=ruling.effective_from,
                    effective_to=ruling.effective_to,
                    term_freqs=dict(tf),
                    title_terms=title_terms,
                    doc_length=doc_len,
                    rate_basis=dict(rate_basis),
                    acceptance_round=meta.acceptance_round,
                )
            )
            for term, count in tf.items():
                doc_freq[term] += 1
                postings_map[term].append((ruling.ruling_id, count))

        num_docs = len(docs)
        idf_table: dict[str, float] = {}
        for term, df in sorted(doc_freq.items()):
            # BM25 标准平滑 IDF，仅基于当前历史生效文档集合计算
            idf_table[term] = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))

        avg_len = (total_len / num_docs) if num_docs > 0 else 0.0
        frozen_postings = {term: tuple(entries) for term, entries in postings_map.items()}
        cache_key = f"gen:{meta.generation_id}|fp:{runtime_fp}|date:{meta.as_of_date}"
        snapshot = ShadowIndexSnapshot(
            meta=meta,
            cache_key=cache_key,
            documents=tuple(docs),
            postings=frozen_postings,
            idf_table=idf_table,
            avg_doc_length=avg_len,
            excluded_future_ids=excluded_future_ids,
            cache_hit=False,
            excluded_pending_ids=excluded_pending_ids,
        )
        self._cache[cache_key] = snapshot
        self._build_counter += 1
        return snapshot

    def get_current_meta(self, role: str = "active") -> IndexGenerationMeta | None:
        row = self.gateway.fetch_one(
            "SELECT * FROM index_generations WHERE role = ? AND status = 'current' ORDER BY generation_id DESC LIMIT 1",
            (role,),
        )
        return self._row_to_meta(row) if row is not None else None

    def get_generation_meta(self, generation_id: int) -> IndexGenerationMeta | None:
        row = self.gateway.fetch_one(
            "SELECT * FROM index_generations WHERE generation_id = ?",
            (generation_id,),
        )
        return self._row_to_meta(row) if row is not None else None

    def list_generations(self) -> list[IndexGenerationMeta]:
        rows = self.gateway.fetch_all("SELECT * FROM index_generations ORDER BY generation_id ASC")
        return [self._row_to_meta(row) for row in rows]
