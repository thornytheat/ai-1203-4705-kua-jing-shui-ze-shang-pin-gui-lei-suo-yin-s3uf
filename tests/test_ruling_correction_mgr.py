"""M8 争议裁定补正受理与分段税率激活单元测试。

覆盖：
- 待核裁定隔离：不进候选、不改已验收候选分数；
- 补正重试幂等：同一补正不重复验收，返回原结论；
- 补正与索引发布并发：候选与税率来自同一受理轮次；
- 同号修订生效期交叠的分段激活与挂起、换税日不等待整包核完；
- 核准税率与归类依据（rate_basis）进入归类结果。
"""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from customs_hs_bulletin.bulletin_pipeline import CustomsBulletinPipeline
from customs_hs_bulletin.chapter_bm25_engine.service import ChapterBm25Engine
from customs_hs_bulletin.hs_revision_vault.service import HsRevisionVaultService
from customs_hs_bulletin.ruling_correction_mgr.service import (
    CorrectionAcceptanceManager,
    canonical_request_hash,
    merge_adjacent_segments,
    normalize_evidence_segment,
)
from customs_hs_bulletin.shadow_index_pub.service import ShadowIndexPublisher
from customs_hs_bulletin.tariff_db import TariffSqliteGateway
from customs_hs_bulletin.tariff_entry_ingest.service import TariffEntryIngestService


def _base_row(ruling_id: str, rate: float, **overrides) -> dict:
    row = {
        "ruling_id": ruling_id,
        "hs_code": "85076000",
        "chapter": "85",
        "goods_name": "锂离子蓄电池组 固态电解质模组",
        "spec_notes": "储能电芯 高能量密度",
        "mfn_rate": rate,
        "effective_from": "2026-01-01",
        "effective_to": "2026-12-31",
        "priority": 10,
    }
    row.update(overrides)
    return row


class TestCorrectionAcceptanceManager(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.gateway = TariffSqliteGateway(Path(self._tmp.name) / "correction_test.sqlite3")
        self.ingest = TariffEntryIngestService()
        self.vault = HsRevisionVaultService(self.gateway)
        self.correction_mgr = CorrectionAcceptanceManager(self.gateway)
        self.publisher = ShadowIndexPublisher(
            self.gateway,
            self.vault,
            correction_manager=self.correction_mgr,
        )
        self.engine = ChapterBm25Engine(self.publisher)
        self.cfg = {
            "k1": 1.35,
            "b": 0.72,
            "title_boost": 2.0,
            "fusion_method": "zscore_calibrated",
            "top_k": 5,
        }

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _seed_old_and_pending(self) -> None:
        old_batch = self.ingest.ingest_rows([_base_row("RUL-OLD-1", 10.0)])
        self.vault.commit_revision_batch("B-OLD", "old", old_batch.accepted)
        pending_batch = self.ingest.ingest_rows(
            [_base_row("RUL-NEW-1", 6.0, review_state="pending_review",
                       effective_from="2026-04-01")]
        )
        self.vault.commit_revision_batch("B-PENDING", "pending", pending_batch.accepted)

    def _correction_request(self, **overrides) -> dict:
        req = {
            "correction_id": "COR-001",
            "ruling_id": "RUL-NEW-1",
            "fallback_ruling_id": "RUL-OLD-1",
            "ticket_id": "DISP-001",
            "operator": "reviewer_a",
            "reason": "暂定税率争议补正",
            "evidence_segments": [
                {
                    "start": "2026-05-01",
                    "end": "2026-07-31",
                    "interval_mode": "closed",
                    "approved_rate": 6.0,
                    "evidence_ref": "公告2026-8号",
                }
            ],
        }
        req.update(overrides)
        return req

    # ------------------------------------------------------------ 待核隔离
    def test_pending_ruling_excluded_from_candidates_and_scores(self) -> None:
        self._seed_old_and_pending()
        pending = self.vault.list_rulings(status="pending_review")
        self.assertEqual([r.ruling_id for r in pending], ["RUL-NEW-1"])

        snap = self.publisher.publish_generation("2026-06-30", self.cfg, role="active")
        # 待核裁定既不进入候选文档，也不参与 DF/IDF 统计
        self.assertNotIn("RUL-NEW-1", snap.meta.ruling_ids)
        self.assertIn("RUL-NEW-1", snap.excluded_pending_ids)
        self.assertEqual([doc.ruling_id for doc in snap.documents], ["RUL-OLD-1"])
        idf_before = dict(snap.idf_table)

        # 再次发布确认待核项不会改变已验收候选的分数
        snap_again = self.publisher.publish_generation("2026-06-30", self.cfg, role="shadow")
        self.assertEqual(snap_again.idf_table, idf_before)
        old_doc = next(doc for doc in snap_again.documents if doc.ruling_id == "RUL-OLD-1")
        self.assertEqual(old_doc.mfn_rate, 10.0)

    # ------------------------------------------------------------ 幂等重试
    def test_identical_correction_retry_is_idempotent(self) -> None:
        self._seed_old_and_pending()
        request = self._correction_request()
        verdict_1 = self.correction_mgr.accept_correction(
            request,
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        self.assertFalse(verdict_1.idempotent_replay)
        self.assertEqual(verdict_1.acceptance_round, 1)
        round_after_first = self.correction_mgr.current_acceptance_round()

        # 完全相同的补正重试：返回原结论，不重复验收、不推进轮次
        verdict_2 = self.correction_mgr.accept_correction(
            dict(request),
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        self.assertTrue(verdict_2.idempotent_replay)
        self.assertEqual(verdict_2.acceptance_round, verdict_1.acceptance_round)
        self.assertEqual(verdict_2.request_hash, verdict_1.request_hash)
        self.assertEqual(
            [v.to_dict() for v in verdict_2.activations],
            [v.to_dict() for v in verdict_1.activations],
        )
        self.assertEqual(self.correction_mgr.current_acceptance_round(), round_after_first)
        self.assertEqual(len(self.correction_mgr.list_verdicts()), 1)

        # 跨进程重开管理器仍能识别同一补正
        reopened_mgr = CorrectionAcceptanceManager(TariffSqliteGateway(self.gateway.db_path))
        verdict_3 = reopened_mgr.get_verdict("COR-001")
        self.assertIsNotNone(verdict_3)
        self.assertEqual(verdict_3.request_hash, canonical_request_hash(request))

    def test_same_correction_id_with_different_payload_rejected(self) -> None:
        self._seed_old_and_pending()
        request = self._correction_request()
        ruling = self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0]
        self.correction_mgr.accept_correction(request, ruling=ruling)
        conflicting = self._correction_request(reason="被篡改的补正理由")
        with self.assertRaises(ValueError) as ctx:
            self.correction_mgr.accept_correction(conflicting, ruling=ruling)
        self.assertIn("CORRECTION_ID_HASH_CONFLICT", str(ctx.exception))

    # ------------------------------------------------------ 分段激活/挂起
    def test_partial_period_activation_holds_remaining_dates(self) -> None:
        self._seed_old_and_pending()
        request = self._correction_request()
        verdict = self.correction_mgr.accept_correction(
            request,
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        # 闭区间证据 [05-01, 07-31] 规整为半开 [05-01, 08-01)
        self.assertEqual(verdict.status, "accepted_partial")
        self.assertEqual(len(verdict.activations), 1)
        act = verdict.activations[0]
        self.assertEqual((act.start, act.end), ("2026-05-01", "2026-08-01"))
        self.assertEqual(act.approved_rate, 6.0)
        self.assertEqual(act.fallback_ruling_id, "RUL-OLD-1")
        self.assertEqual(act.acceptance_round, 1)

        held_starts = [(seg.start, seg.end) for seg in verdict.held_segments]
        self.assertIn(("2026-04-01", "2026-05-01"), held_starts)
        self.assertIn(("2026-08-01", "2026-12-31"), held_starts)

        # 受理后待核裁定转为 active
        self.assertEqual(
            [r.status for r in self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])],
            ["active"],
        )

    def test_activated_rate_used_on_tax_change_day_without_full_package(self) -> None:
        self._seed_old_and_pending()
        self.correction_mgr.accept_correction(
            self._correction_request(),
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        # 整包尚未核完，但换税日（2026-05-01 起）已可先启用新税率
        snap_may = self.publisher.publish_generation("2026-05-15", self.cfg, role="active")
        docs = {doc.ruling_id: doc for doc in snap_may.documents}
        self.assertIn("RUL-NEW-1", docs)
        # 旧裁定在激活时段被压制，避免同税号双候选
        self.assertNotIn("RUL-OLD-1", docs)
        new_doc = docs["RUL-NEW-1"]
        self.assertEqual(new_doc.mfn_rate, 6.0)
        self.assertEqual(new_doc.rate_basis["rate_source"], "correction_activation")
        self.assertEqual(new_doc.rate_basis["correction_id"], "COR-001")
        self.assertEqual(new_doc.rate_basis["fallback_ruling_id"], "RUL-OLD-1")
        self.assertEqual(snap_may.meta.acceptance_round, 1)

        # 挂起日期仍沿用旧裁定税率
        snap_sep = self.publisher.publish_generation("2026-09-15", self.cfg, role="shadow")
        docs_sep = {doc.ruling_id: doc for doc in snap_sep.documents}
        self.assertIn("RUL-OLD-1", docs_sep)
        self.assertNotIn("RUL-NEW-1", docs_sep)
        self.assertEqual(docs_sep["RUL-OLD-1"].mfn_rate, 10.0)

    def test_rejection_when_no_evidence_intersects_window(self) -> None:
        self._seed_old_and_pending()
        request = self._correction_request(
            evidence_segments=[
                {
                    "start": "2027-01-01",
                    "end": "2027-02-01",
                    "interval_mode": "half_open",
                    "approved_rate": 6.0,
                    "evidence_ref": "未来公告",
                }
            ]
        )
        verdict = self.correction_mgr.accept_correction(
            request,
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
        )
        self.assertEqual(verdict.status, "rejected_no_basis")
        self.assertEqual(verdict.activations, ())
        self.assertEqual(self.correction_mgr.current_acceptance_round(), 0)
        # 被驳回后裁定仍保持待核，不进入候选
        snap = self.publisher.publish_generation("2026-06-30", self.cfg, role="active")
        self.assertIn("RUL-NEW-1", snap.excluded_pending_ids)

    # ------------------------------------------------------------ 归类依据
    def test_classification_carries_rate_basis(self) -> None:
        self._seed_old_and_pending()
        self.correction_mgr.accept_correction(
            self._correction_request(),
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        self.publisher.publish_generation("2026-05-15", self.cfg, role="active")
        response = self.engine.classify("固态电解质锂离子蓄电池模组", config=self.cfg)
        self.assertEqual(response.status_code, "OK")
        self.assertEqual(response.acceptance_round, 1)
        top = response.candidates[0]
        self.assertEqual(top.hs_code, "85076000")
        self.assertEqual(top.mfn_rate, 6.0)
        self.assertEqual(top.rate_basis["rate_source"], "correction_activation")
        self.assertEqual(top.rate_basis["evidence_ref"], "公告2026-8号")
        self.assertIn("COR-001", top.rate_basis["basis_note"])

    # ------------------------------------------------------------ 同轮并发
    def test_concurrent_correction_and_publish_share_single_round(self) -> None:
        self._seed_old_and_pending()
        barrier = threading.Barrier(2)
        errors: list[Exception] = []

        def publish_worker() -> None:
            try:
                barrier.wait(timeout=5)
                snap = self.publisher.publish_generation("2026-06-30", self.cfg, role="active")
                # 发布期间无论补正是否已落库，世代内候选与税率必须来自同一轮
                rounds = {doc.acceptance_round for doc in snap.documents}
                self.assertEqual(rounds, {snap.meta.acceptance_round})
                if snap.meta.acceptance_round == 0:
                    self.assertIn("RUL-NEW-1", snap.excluded_pending_ids)
                else:
                    doc_ids = {doc.ruling_id for doc in snap.documents}
                    self.assertIn("RUL-NEW-1", doc_ids)
                    self.assertNotIn("RUL-OLD-1", doc_ids)
            except Exception as exc:  # pragma: no cover - 仅用于线程内断言收集
                errors.append(exc)

        def correction_worker() -> None:
            try:
                barrier.wait(timeout=5)
                self.correction_mgr.accept_correction(
                    self._correction_request(),
                    ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
                    fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
                )
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=publish_worker), threading.Thread(target=correction_worker)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])

        # 串行重放确认最终状态一致：同轮台账可被新一轮发布读取
        later = self.publisher.publish_generation("2026-06-30", self.cfg, role="shadow")
        self.assertEqual(later.meta.acceptance_round, 1)
        self.assertEqual(
            {doc.ruling_id for doc in later.documents},
            {"RUL-NEW-1"},
        )

    def test_publish_round_pins_ledger_visibility(self) -> None:
        self._seed_old_and_pending()
        # 第一轮补正只激活 5 月
        req_1 = self._correction_request(
            correction_id="COR-R1",
            evidence_segments=[
                {
                    "start": "2026-05-01",
                    "end": "2026-06-01",
                    "interval_mode": "half_open",
                    "approved_rate": 6.0,
                    "evidence_ref": "公告2026-8号",
                }
            ],
        )
        v1 = self.correction_mgr.accept_correction(
            req_1,
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        self.assertEqual(v1.acceptance_round, 1)
        snap_r1 = self.publisher.publish_generation("2026-06-30", self.cfg, role="active")
        self.assertEqual(snap_r1.meta.acceptance_round, 1)

        # 第二轮补正在发布之后到达：不得回改已发布世代的税率
        req_2 = self._correction_request(
            correction_id="COR-R2",
            evidence_segments=[
                {
                    "start": "2026-06-01",
                    "end": "2026-09-01",
                    "interval_mode": "half_open",
                    "approved_rate": 5.5,
                    "evidence_ref": "公告2026-12号",
                }
            ],
        )
        v2 = self.correction_mgr.accept_correction(
            req_2,
            ruling=self.vault.list_rulings(ruling_ids=["RUL-NEW-1"])[0],
            fallback_ruling=self.vault.list_rulings(ruling_ids=["RUL-OLD-1"])[0],
        )
        self.assertEqual(v2.acceptance_round, 2)

        # 重放旧世代仍只看到第 1 轮台账：6 月 30 日落在第 1 轮挂起段，
        # 补正裁定不启用申报税率，由旧裁定 fallback
        replay = self.publisher.load_snapshot(config=self.cfg, generation_id=snap_r1.meta.generation_id)
        replay_docs = {doc.ruling_id: doc for doc in replay.documents}
        self.assertIn("RUL-OLD-1", replay_docs)
        self.assertNotIn("RUL-NEW-1", replay_docs)
        self.assertEqual(replay_docs["RUL-OLD-1"].mfn_rate, 10.0)
        self.assertEqual(replay.meta.acceptance_round, 1)

        # 第 1 轮激活日（5 月中）的税率被钉在 6.0，第 2 轮回改不影响旧世代
        replay_may = self.publisher.load_snapshot(config=self.cfg, generation_id=snap_r1.meta.generation_id)
        # 重新以第 1 轮视角在 5 月发布等价快照核验台账封顶
        may_r1 = self.publisher.publish_generation("2026-05-15", self.cfg, role="shadow")
        may_doc = next(doc for doc in may_r1.documents if doc.ruling_id == "RUL-NEW-1")
        self.assertEqual(may_doc.mfn_rate, 6.0)
        self.assertEqual(may_doc.rate_basis["acceptance_round"], 1)
        self.assertEqual(replay_may.meta.acceptance_round, 1)

        # 新世代看到第 2 轮税率（6 月 30 日已被第 2 轮证据覆盖）
        snap_r2 = self.publisher.publish_generation("2026-06-30", self.cfg, role="shadow")
        self.assertEqual(snap_r2.meta.acceptance_round, 2)
        new_doc = next(doc for doc in snap_r2.documents if doc.ruling_id == "RUL-NEW-1")
        self.assertEqual(new_doc.mfn_rate, 5.5)

    # ------------------------------------------------------------ 纯函数
    def test_closed_interval_normalized_to_half_open(self) -> None:
        seg = normalize_evidence_segment(
            {
                "start": "2026-05-01",
                "end": "2026-05-01",
                "interval_mode": "closed",
                "approved_rate": 6.0,
                "evidence_ref": "X",
            }
        )
        self.assertEqual((seg.start, seg.end), ("2026-05-01", "2026-05-02"))

    def test_merge_adjacent_segments(self) -> None:
        from datetime import date

        merged = merge_adjacent_segments(
            [
                (date(2026, 5, 1), date(2026, 6, 1)),
                (date(2026, 6, 1), date(2026, 7, 1)),
                (date(2026, 9, 1), date(2026, 10, 1)),
            ]
        )
        self.assertEqual(
            merged,
            [(date(2026, 5, 1), date(2026, 7, 1)), (date(2026, 9, 1), date(2026, 10, 1))],
        )


class TestCorrectionPipelineWiring(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.project_root = Path(__file__).resolve().parent.parent
        self.pipe = CustomsBulletinPipeline(
            db_path=self.tmp_dir / "pipe.sqlite3",
            snapshot_dir=self.tmp_dir / "snapshots",
            policy_path=self.project_root / "configs/tariff_policy.json",
            weights_path=self.project_root / "configs/bm25_weights.json",
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_pipeline_accept_correction_and_activation_plan(self) -> None:
        ingest_res = self.pipe.ingest_rows(
            "B1",
            "case",
            [
                _base_row("RUL-P-OLD", 10.0),
                _base_row("RUL-P-NEW", 6.0, review_state="pending_review",
                          effective_from="2026-03-01"),
            ],
        )
        self.assertEqual(ingest_res["vault_commit"]["blocked_for_promotion"], False)

        request = {
            "correction_id": "COR-PIPE-1",
            "ruling_id": "RUL-P-NEW",
            "fallback_ruling_id": "RUL-P-OLD",
            "ticket_id": "DISP-P-1",
            "operator": "reviewer_p",
            "reason": "分段补正",
            "evidence_segments": [
                {
                    "start": "2026-04-01",
                    "end": "2026-05-31",
                    "interval_mode": "closed",
                    "approved_rate": 6.0,
                    "evidence_ref": "公告P",
                }
            ],
        }
        verdict = self.pipe.accept_ruling_correction(request)
        self.assertEqual(verdict["status"], "accepted_partial")
        self.assertEqual(verdict["acceptance_round"], 1)
        # 幂等：走门面重试同样回原结论
        replay = self.pipe.accept_ruling_correction(dict(request))
        self.assertTrue(replay["idempotent_replay"])

        plan = self.pipe.correction_activation_plan("RUL-P-NEW")
        self.assertEqual(plan["as_of_round"], 1)
        self.assertEqual(plan["activations"][0]["start"], "2026-04-01")
        self.assertEqual(plan["activations"][0]["end"], "2026-06-01")

        self.pipe.publish_index(as_of_date="2026-05-15", role="active")
        result = self.pipe.classify_and_audit("固态电解质锂离子蓄电池模组", record_audit=True)
        top = result["classification"]["candidates"][0]
        self.assertEqual(top["mfn_rate"], 6.0)
        self.assertEqual(top["rate_basis"]["rate_source"], "correction_activation")
        # 审计回执落盘内容必须包含归类依据
        receipt = self.pipe.audit_service.get_receipt(
            result["audit_receipt"]["receipt_id"]
        )
        self.assertIsNotNone(receipt)
        cand_payload = receipt.payload["classification"]["candidates"][0]
        self.assertEqual(cand_payload["rate_basis"]["correction_id"], "COR-PIPE-1")

        status = self.pipe.system_status()
        self.assertEqual(status["current_acceptance_round"], 1)
        self.assertEqual(status["correction_case_count"], 1)


if __name__ == "__main__":
    unittest.main()
