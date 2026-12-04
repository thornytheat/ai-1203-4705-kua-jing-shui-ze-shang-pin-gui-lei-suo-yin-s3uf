# 跨境税则商品归类索引技术契约规范（SPEC）

## 1. 模块依赖 DAG 契约

7 个独立业务子包严格遵循单向有向无环依赖，跨模块只允许导入公开 `contracts` / `service` 接口，禁止循环依赖：

```
M1 tariff_entry_ingest
  └──► M2 hs_revision_vault (+ tariff_db)
         ├──► M8 ruling_correction_mgr (+ tariff_db)
         └──► M3 shadow_index_pub
                ├──► M4 ruling_revoke_mgr
                └──► M5 chapter_bm25_engine
                       └──► M6 duty_conflict_check
                              └──► M7 customs_replay_audit (+ tariff_db)
```

> M8 依赖 M2 的裁定查询与 `tariff_db` 持久化；M3 在发布期读取 M8 的受理轮次与分段税率台账。依赖方向保持单向无环。

## 2. 核心数据契约与边界规则

### 2.1 HS 编码前导零保形
- 所有 `hs_code` 必须为 6、8 或 10 位纯数字字符串（如 `"01012100"`、`"03021400"`）。
- 禁止以 `int` 或 `float` 传入或存储，系统同时记录 `leading_zero_count` 供关务核对。

### 2.2 字符级 Offset 对齐契约
- 对含全角字母、数字、组合变音符、中英混排和 Emoji 的商品品名，`tokenize_with_offsets` 为每个 `TokenSpan` 记录 `[char_start, char_end)`。
- 恒等式要求：`raw_text[span.char_start:span.char_end] == span.raw_slice`。

### 2.3 重复业务键冲突归因与生效窗重叠判定
- 同一批次出现相同 `ruling_id` 时，按优先级降序、生效日更晚、先到保留三条规则仲裁，被取代行进入 `ConflictRecord` 并保留差异字段与完整快照。
- 税则生效时间窗显式声明 `interval_mode`（默认 `half_open` 即 `[effective_from, effective_to)`，可选 `closed` 即 `[effective_from, effective_to]`）。同 `hs_code` 重叠区间写入 `OverlapAlert` 并默认阻断放行。

### 2.4 防未来穿越 IDF 与缓存失效契约
- 索引构建与 BM25 平滑 IDF：
  `IDF(t) = ln(1 + (N_eff - df_eff(t) + 0.5) / (df_eff(t) + 0.5))`
  其中 `N_eff` 与 `df_eff(t)` 仅统计满足 `effective_from <= as_of_date` 且未作废的裁定。修改或新增未来生效裁定对历史 `as_of_date` 的 IDF 影响严格为 `0`。
- 快照缓存键固定为 `gen:<generation_id>|fp:<config_fingerprint>|date:<as_of_date>`；权重变更、新世代发布或撤单回滚时立即失效并重建。

### 2.5 异构分数校准、IPS 纠偏与空命中语义
- BM25 分数与字符 n-gram 余弦相似度通过 Z-Score 标准化或 RRF（`1 / (rrf_k + rank)`）融合，满足正比例缩放不变性。
- 曝光位置纠偏采用逆倾向权重 `propensity = max(0.15, (1 / pos) ** ips_decay)`。
- 无命中查询返回 `status_code="EMPTY_MATCH"` 且候选列表为空；离线评估在空正样本与全负场景下返回约定状态码（`ALL_EMPTY_POSITIVE` / `PARTIAL_EMPTY_POSITIVE`），零除零异常。

### 2.6 撤单回滚世代单调性
- 每次撤单回滚后，新签发的 `generation_id` 必须严格大于回滚前当前正式世代号，并在 `ruling_revocations` 中保留工单号、操作员、撤单原因与作废裁定列表。

### 2.7 争议裁定补正受理与分段税率激活
- 增量行可声明 `review_state`：`standard`（默认）或 `pending_review`。待核裁定以 `pending_review` 状态落库，**既不进入归类候选，也不参与 DF/IDF 统计**，且其与现行税则的生效期交叠不产生阻断性 `OverlapAlert`；发布快照须在 `excluded_pending_ids` 中登记被隔离的待核裁定编号。
- 补正受理（`correction_cases` + `rate_activation_ledger`）以证据段与裁定窗求交，统一规整为半开日区间 `[start, end)`（闭区间证据 `[s, e]` 转换为 `[s, e+1day)`），仅窗口内且带明确 `approved_rate` 的日期可激活新税率；窗口内其余日期进入 `held_segments`，沿用 `fallback_ruling_id` 旧裁定税率。整包未核完时，已确认时段可先启用，避免错过换税日。
- **受理幂等**：以 `correction_id` 为主键、请求体确定性 SHA-256（`request_hash`，唯一约束）为辅键。相同补正重试直接返回首次结论（`idempotent_replay=true`），不重复验收、不递增 `acceptance_round`、不重复写台账；同 `correction_id` 但请求体哈希不一致时拒绝并报 `CORRECTION_ID_HASH_CONFLICT`。
- **同轮验收**：每次有效受理产生单调递增的 `acceptance_round`。索引发布在事务开始前快照当前轮次并持久化到 `index_generations.acceptance_round`，候选筛选、台账税率与旧裁定压制一律只取 `acceptance_round <= 该轮` 的记录；发布期间到达的补正不影响本世代，重放旧世代也不被后续补正污染。网关 `RLock` 串行化补正受理与索引发布，杜绝跨轮混用。
- **同号修订交叠裁决**：激活当日，补正裁定按台账核准税率出候选、同 HS 编码旧裁定被压制（退为挂起日 fallback）；挂起当日，补正裁定不启用其申报税率，由旧裁定正常出候选。任一日期同 HS 编码至多一个有效候选。
- 每个入索引文档与归类候选必须携带 `rate_basis`（`rate_source`、`correction_id`、`evidence_ref`、`basis_note`、`fallback_ruling_id`、`acceptance_round` 等）以及世代级 `acceptance_round`，审计回执原样留存归类所用依据。
