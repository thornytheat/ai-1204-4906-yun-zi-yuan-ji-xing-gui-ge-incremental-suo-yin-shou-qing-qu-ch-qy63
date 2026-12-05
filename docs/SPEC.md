# 规格与数据契约规范（SPEC）

本文档定义 `cloud_sku_index` 七个独立子包之间的数据结构契约、核心数值与排序公式、SQLite WAL 状态传播约定、原因码字典及跨模块守恒不变量。

## 1. 模块依赖有向无环图（DAG）

跨模块依赖严格遵循无环拓扑，仅通过各子包的 `contracts.py`、`service.py` 或 `__init__.py` 公开接口衔接：

- `M1 flavor_stream_intake`：无模块间依赖（仅依赖 `core`）
- `M2 az_attr_indexer` → `M1.contracts`
- `M4 shard_pointer_vault`：无模块间依赖（仅依赖 `core`）
- `M3 capacity_tombstone_gc` → `M4.contracts`, `M4.service`
- `M5 zone_rollback_guard` → `M4.contracts`, `M4.service`, `M3.contracts`, `M3.service`
- `M6 spec_facet_querier` → `M2.contracts`, `M4.contracts`, `M4.service`, `M3.contracts`, `M3.service`
- `M7 compute_index_ledger` → `M4.contracts`, `M4.service`, `M3.contracts`, `M3.service`, `M5.contracts`

## 2. 核心实体与主键约定

- **复合机型主键（`sku_key`）**：`<az_code>::<sku_id>`（例如 `cn-east-1a::ecs.gn8v.8xlarge`）。同一规格在不同可用区拥有独立库存、墓碑与活跃态。
- **半开预留时间窗（`ReservationWindow`）**：`[start_ts, end_ts)`，归属判定为 `start_ts <= event_ts < end_ts`。边界时刻 `event_ts == end_ts` 归入下一相邻窗口 `[end_ts, end_ts + window_seconds)`。
- **因果水位线（`cutoff_ts`）**：所有 `event_ts > cutoff_ts` 的事件在进入任何统计、去重或倒排分片构建前立即隔离，原因码记为 `FUTURE_TS_LEAK`。

## 3. 核心数学与排序公式

### 3.1 Welford 单趟在线归约与零方差防护（M2）

对数值特征集合 `F = {vcpu, memory_gib, nvme_gb, net_gbps, price_per_hr}`，按样本序列 `x_1, ..., x_n` 单趟更新：

- `delta = x_i - mean_{i-1}`
- `mean_i = mean_{i-1} + delta / i`
- `delta_2 = x_i - mean_i`
- `M2_i = M2_{i-1} + delta * delta_2`
- `var = max(0.0, M2_n / n)`
- `std_safe = sqrt(var + eps)`，默认 `eps = 1e-12`
- 若 `var <= 1e-18`，标记 `is_constant = True` 且标准化向量分量直接置 `0.0`；否则 `z = (x - mean) / std_safe`。
- 数值容限：相对高精度参考方差绝对误差 `< 1e-9`（即使在 `1e7 + 1e-3` 大常数偏移分布下）。

### 3.2 多规则优先级裁决（M3）

当多条策略规则同时命中同一 `(az_code, sku_id)` 的容量/故障信号时，所有命中规则按元组 `(-priority, rule_id)` 排序：

- 首元素决定 `winning_action ∈ {TOMBSTONE, PROTECT, SOFT_THROTTLE}` 与 `winning_rule_id`；
- 若命中规则包含 ≥2 种不同动作，标记 `has_conflict = True` 并记录 `conflict_actions` 与 `matched_rule_ids`；
- 裁决结果对输入规则注册顺序严格置换不变。

### 3.3 双路 RRF 秩融合与 IPS 曝光纠偏（M6）

- 词法通道（BM25）：`k1 = 1.2, b = 0.75`，按得分降序、主键升序转为 1-based 秩 `r_lex`。
- 规格近邻通道：在 Welford 归一化空间计算欧氏距离 `d`，近邻得分 `1 / (1 + d)`，转为 1-based 秩 `r_spec`。
- RRF 融合得分：`score_rrf(u) = w_lex / (rrf_k + r_lex(u)) + w_spec / (rrf_k + r_spec(u))`（默认 `rrf_k = 60`）。
- 尺度不变性：将任一通道原始分乘以任意正系数 `c > 0`，两路秩向量与 `score_rrf` 精确不变。
- IPS 曝光纠偏：对历史曝光位置 `pos >= 1`，定义 `propensity(pos) = max(floor, pos^(-gamma))`（默认 `gamma = 0.7, floor = 0.15`），逆倾向权重 `w_ips = 1 / propensity(pos)`，纠偏效用 `utility = score_rrf * w_ips`。

### 3.4 复合配置指纹（M5）

缓存有效键按 `sha256(canonical_json({code_version, upstream_config, generation, tombstone_digest}))` 计算。任意上游超参、分桶边界、世代或墓碑集合变化均导致指纹漂移，命中即自动驱逐旧项并返回 `CACHE_STALE_INVALIDATED`。

### 3.5 历史曝光证据权重口径、会话去重、世代隔离与排序回执（M6）

当检索请求携带历史曝光证据（`FacetSearchRequest.exposure_evidence`，记录可为 `ExposureObservation` 或等价 JSON 映射；HTTP/CLI 亦接受 `exposure_events`/`exposure_records`/`exposures`/`evidence` 等别名），或服务证据台账（`InMemoryExposureEvidenceRegistry` / `SqliteExposureEvidenceRegistry`，HTTP 入口 `POST /api/v1/query/exposure-evidence`）中存在同命名空间、同查询域的记录时，M6 按以下**确定性裁定口径**计算证据权重，并在 `FacetSearchResponse.ranking_receipt`（JSON 别名 `receipt`）中交出可核验回执。

**口径裁定（同时否定两种朴素做法）：**

1. **否定“按出现次数累计加权”**：热门词下首位机型在每次查询中都被曝光，累计次数反映的是历史位置优势与曝光机会，不是质量；若以次数直接加分/乘权会形成“位置优势 → 更多曝光 → 更高权重”的正反馈。因此原始出现次数**永不进入得分或权重**；去重后的会话单元数 `n_u` 仅用于可靠性收缩系数与样本充分性闸门。
2. **否定“只按曝光位置折算且不做样本收缩”**：单条或少数位置观测噪声极大（如一次落在第 12 位即产生接近上限的 IPS 乘数），会放大小样本噪声。位置信号先在**会话去重单元**上取中位数，再做经验贝叶斯式向中性权重 `1.0` 的收缩，并受全局样本闸门约束。

**裁定流水线（纯函数、可复算）：**

- 查询域匹配：记录无 `query_ref` 视为查询无关；否则按 `query_fingerprint(text) = "qfp:" + sha256(canonical(tokenize_query_text(text)))` 匹配（兼容原始文本与 `qfp:`/`sha256:` 指纹）。不匹配隔离为 `QUERY_SCOPE_MISMATCH`。
- 世代隔离：本次检索严格运行于活跃指针世代 `G = active_generation`。记录显式 `generation != G` 一律隔离为 `CROSS_GENERATION_EVIDENCE`，不进入任何聚合；`generation` 缺省的内联记录按请求上下文绑定到 `G`，台账摄入时用当时活跃指针补盖世代。世代切换若因乐观锁陈旧版本失败（`STALE_VERSION_CONFLICT`），活跃指针仍为旧世代，失败目标世代的证据因此不可能与旧世代混用；切换成功后口径自动只采用新世代证据。
- 会话去重：去重键为 `(session_id, query_fingerprint, sku_key)`，同键多行（同一会话重复执行同一查询、重复上报同一机型曝光）只保留最早序列的一个证据单元，抑制数计入回执；`session_id` 为空的记录因无法证明同会话身份，每条独立计为一个单元（保守不合并）。
- 单机型校准（`u` 的去重单元数 `n_u`，位置序列 `p_1..p_n`，中位数 `m_u = median(p)`）：
  - `π(m) = max(floor, min(1, m^(-gamma)))`，`w_raw = 1 / π(m)`（默认 `gamma=0.7, floor=0.15`，与 3.3 的截断 IPS 同口径）；
  - 可靠性系数 `alpha_u = n_u / (n_u + kappa)`（默认 `kappa = reliability_prior_strength = 2.0`；`n=1` 时 `alpha=1/3`，强收缩）；
  - 收缩权重 `w_shrunk(u) = 1 + alpha_u * (w_raw(u) - 1)`，恒有 `1 <= w_shrunk <= w_raw <= 1/floor`；
  - 闸门通过时 `w_applied = w_shrunk`，否则 `w_applied = 1`。无证据的候选键权重取中性 `1.0`。
- 样本充分性闸门：`N = 全部去重单元数`、`C = 有证据的机型数`；仅当 `N >= min_total_units`（默认 4）且 `C >= min_covered_skus`（默认 2）且策略 `enable_correction=true` 时 `correction_enabled=true`、`decision_code=EVIDENCE_SUFFICIENT`；否则纠偏关闭、排序回退纯 RRF：样本不足为 `INSUFFICIENT_EVIDENCE`（回执 `decision_basis` 给出实际值/阈值与缺失项），策略关闭为 `EVIDENCE_CORRECTION_DISABLED`，完全无证据为 `NO_EXPOSURE_EVIDENCE`。阈值与收缩强度可在 `configs/sku_shard_policy.json` 的 `ranking.evidence_weighting` 配置，并可经请求 `evidence_policy` 逐请求覆盖。
- 融合排序：`utility(u) = score_rrf(u) * w_applied(u)`，排序键 `(-utility, -rrf_score, sku_key)`（与既有 IPS 路径的次序约定一致）。请求仅含旧版 `exposure_positions` 映射时，沿用 3.3 的直接截断 IPS（回执模式 `LEGACY_POSITION_MAP`，不做去重/收缩/闸门）；富证据路径与旧映射同时存在时富证据口径优先，旧映射不重复加权。

**排序回执（`RankingReceipt`）可核验性：**

- 回执包含 `receipt_id`、`receipt_version`（`ranking-receipt-v1`）、`scheme`、`namespace`、`query_text`、`query_fingerprint`、`active_generation`、`active_shard_id`、`evidence_mode`（`HISTORICAL_EXPOSURE_LEDGER` / `LEGACY_POSITION_MAP` / `NONE`）、`correction_enabled`、`decision_code`、`decision_message`、`decision_basis`（原始/匹配/隔离/去重/有效单元/覆盖机型/阈值/隔离原因计数）、`calibration`（公式与全部超参及两项否定裁定）、`session_dedup`、`generation_scope`（含逐条隔离记录）、`evidence_rows`（每机型 `session_units/distinct_sessions/positions/position_median/reliability_alpha/raw_ips_weight/shrunk_weight/applied_weight/generation`）、`ranking_rows`（每名次 `rank/sku_key/rrf_score/channel ranks/applied_evidence_weight/final_utility`）。
- 完整性摘要：`receipt_sha256 = sha256(canonical_json(receipt_core))`，核心为回执全字段排除 `receipt_sha256`、`receipt_id`、`generated_at`；`receipt_id = "rr-" + receipt_sha256[:16]`。
- 核验入口：`cloud_sku_index.spec_facet_querier.verify_ranking_receipt(receipt_dict)`、`SpecFacetQuerierService.verify_receipt` 或 `POST /api/v1/query/receipt/verify`（请求体 `{"receipt": {...}}` 或裸回执/完整响应信封）。核验重算摘要与 id、名次连续性、`final_utility ≈ rrf_score * applied_evidence_weight`、最终排序键序、按公式重算每个证据行权重与 `alpha`、闸门一致性以及证据行世代隔离；返回 `{"valid": bool, "checks": {...}, "errors": [...]}`，篡改任一数值即 `RECEIPT_DIGEST_MISMATCH`。

## 4. SQLite WAL 跨模块状态传播

数据库强制开启 `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;`：

1. `shard_pointers` 与 `shard_snapshots`（M4）：在同一 `BEGIN IMMEDIATE` 事务中落盘快照并按 `WHERE namespace=? AND lock_version=?` 推进指针；陈旧版本返回 `STALE_VERSION_CONFLICT`（HTTP 409）。
2. `sku_tombstones`（M3）：墓碑记录显式绑定 `(namespace, generation, sku_key)`；GC 仅回收 `generation < min_retained_generation AND generation != active_generation`。
3. `rollback_events`（M5）：异常批次满足售罄率超限、活跃机型低于下限、隔离率超限或探活失败时，经 M4 乐观锁回退至上一健康世代，清空命名空间缓存并写入回滚审计。
4. `reconcile_ledger`（M7）：汇总指针、分片文档、墓碑与回滚历史，落库台账并通过 `tempfile + fsync + os.replace` 原子写出带 `sheet_sha256` 的核验单 JSON。

## 5. 错误码与退化状态码表

| 状态/错误码 | 所属模块 | 含义 |
|---|---|---|
| `FUTURE_TS_LEAK` | M1 | `event_ts > cutoff_ts`，隔离防未来时间穿越 |
| `HALF_OPEN_UPPER_BOUND_EXCLUDED` | M1 | `event_ts == window_end_ts`，违反半开区间右开约定 |
| `STALE_VERSION_CONFLICT` | M4 | `expected_version != actual_version`，乐观锁拒绝陈旧覆盖 |
| `STAGE_DAG_CYCLE` | M5 | 计算阶段依赖图存在有向环 |
| `CACHE_STALE_INVALIDATED` | M5 | 上游配置或墓碑指纹变化，自动驱逐陈旧缓存 |
| `EMPTY_ACTIVE_RESULT` | M6 | 无满足筛选条件的活跃机型 |
| `ALL_MATCHES_TOMBSTONED` | M6 | 匹配机型已全部在当前世代被撤单墓碑屏蔽 |
| `EMPTY_POSITIVE_SET` | M6 | 评测查询无正样本，规避 `0/0` 除零并安全返回 `0.0` |
| `EVIDENCE_SUFFICIENT` | M6 | 去重会话单元与覆盖机型达到闸门，回执声明纠偏已启用及依据 |
| `INSUFFICIENT_EVIDENCE` | M6 | 历史样本低于 `min_total_units/min_covered_skus`，回执声明纠偏未启用并回退纯 RRF |
| `NO_EXPOSURE_EVIDENCE` | M6 | 本次查询未采用任何历史曝光证据，回执为 `NONE` 模式 |
| `EVIDENCE_CORRECTION_DISABLED` | M6 | 样本充足但策略 `enable_correction=false`，回执记录策略关闭依据 |
| `LEGACY_POSITION_IPS_APPLIED` | M6 | 仅提供旧版 `exposure_positions` 映射，按直接截断 IPS 排序并出回执 |
| `CROSS_GENERATION_EVIDENCE` | M6 | 证据记录世代与活跃指针不一致，隔离不入权（世代切换失败防护） |
| `QUERY_SCOPE_MISMATCH` | M6 | 证据记录的查询域与本次查询指纹不匹配，隔离不入权 |
| `INVALID_POSITION` / `MISSING_SKU_KEY` / `INVALID_GENERATION` | M6 | 证据记录字段非法，拒绝并计入回执隔离台账 |
| `EVIDENCE_INGESTED` / `EVIDENCE_ALL_REJECTED` / `EVIDENCE_EMPTY_BATCH` | M6 | 曝光证据台账摄入结果状态码 |
| `ZOMBIE_SKUS_EXPOSED` | M7 | 观测返回集与当前世代墓碑存在交集，触发对账告警 |
