# 系统设计文档 · 云资源机型规格增量索引与售罄区撤单回滚（`cloud_sku_index`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：围绕多可用区算力机型增量变更流，构建带 Welford 稳定规格归一化的属性倒排分片，通过 SQLite WAL 世代指针乐观锁、优先级裁决撤单墓碑、配置指纹驱动的原子回滚与 RRF/IPS 秩融合检索，输出零僵尸机型活跃分片与守恒核验单。
- 使用者与场景：云资源调度与搜索推荐工程师在多可用区库存高频变动、局部可用区售罄与异常发布故障场景下，验证增量分片发布、防未来穿越、防僵尸机型暴露与原子回滚一致性。
- **业务对象与输出**：对象：多可用区算力机型库存变更流与属性分片索引；结果：零僵尸机型活跃分片指针与售罄撤单回滚核验单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 多可用区机型变更流接入 | 解析算力机型变更流、校验半开预留窗并过滤未来时间戳穿越记录 | `POST /api/v1/intake/parse` | `src/cloud_sku_index/flavor_stream_intake/stream_parser.py` `src/cloud_sku_index/flavor_stream_intake/contracts.py` `src/cloud_sku_index/flavor_stream_intake/service.py` | `tests/test_flavor_stream_intake.py` |
| 属性倒排与稳定归一化 | 构建可用区与规格属性倒排分片并执行 Welford 单趟方差归一化 | `POST /api/v1/shards/publish` | `src/cloud_sku_index/az_attr_indexer/inverted_builder.py` `src/cloud_sku_index/az_attr_indexer/contracts.py` `src/cloud_sku_index/az_attr_indexer/service.py` | `tests/test_az_attr_indexer.py` |
| 售罄区撤单墓碑与 GC | 裁决多规则优先级冲突、持久化世代绑定墓碑并按水位安全回收 | `POST /api/v1/tombstones/apply` | `src/cloud_sku_index/capacity_tombstone_gc/tombstone_engine.py` `src/cloud_sku_index/capacity_tombstone_gc/contracts.py` `src/cloud_sku_index/capacity_tombstone_gc/service.py` | `tests/test_capacity_tombstone_gc.py` |
| 活跃分片世代指针库 | 持久化活跃世代指针与历史快照并通过版本号乐观锁拒绝陈旧提交 | `GET /api/v1/pointers/active` | `src/cloud_sku_index/shard_pointer_vault/pointer_store.py` `src/cloud_sku_index/shard_pointer_vault/contracts.py` `src/cloud_sku_index/shard_pointer_vault/service.py` | `tests/test_shard_pointer_vault.py` |
| 异常批次原子回滚守卫 | 校验阶段 DAG 无环、基于配置指纹自动失效缓存并触发世代原子回滚 | `POST /api/v1/rollback/evaluate` | `src/cloud_sku_index/zone_rollback_guard/rollback_coordinator.py` `src/cloud_sku_index/zone_rollback_guard/contracts.py` `src/cloud_sku_index/zone_rollback_guard/service.py` | `tests/test_zone_rollback_guard.py` |
| 活跃分片秩融合检索 | 按活跃世代指针剔除墓碑执行 BM25+规格近邻 RRF 融合与 IPS 纠偏；对历史曝光证据执行会话去重、世代隔离、可靠性收缩与样本闸门，并输出可核验排序回执 | `POST /api/v1/query/facets` `POST /api/v1/query/exposure-evidence` `POST /api/v1/query/receipt/verify` | `src/cloud_sku_index/spec_facet_querier/rrf_executor.py` `src/cloud_sku_index/spec_facet_querier/exposure_evidence.py` `src/cloud_sku_index/spec_facet_querier/contracts.py` `src/cloud_sku_index/spec_facet_querier/service.py` | `tests/test_spec_facet_querier.py` `tests/test_spec_evidence_receipt.py` |
| 跨模块守恒对账台账 | 核验入流/索引/活跃/墓碑守恒与零僵尸约束并原子导出核验单 JSON | `GET /api/v1/ledger/reconcile` | `src/cloud_sku_index/compute_index_ledger/reconcile_auditor.py` `src/cloud_sku_index/compute_index_ledger/contracts.py` `src/cloud_sku_index/compute_index_ledger/service.py` | `tests/test_compute_index_ledger.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | 同一机型同时命中可用区故障、预留池保护与维护排空规则；直觉处理易导致：按代码注册顺序覆盖导致撤单/保护结论随规则排列漂移 | 按 `(-priority, rule_id)` 显式裁决并输出完整冲突规则集 | `src/cloud_sku_index/capacity_tombstone_gc/tombstone_engine.py:40` | `tests/test_capacity_tombstone_gc.py::TestCapacityTombstoneGc::test_multi_rule_priority_order_invariance` |
| 半开时间与数值区间边界 | 预留资源时间窗边界时刻 `ts == end` 到达；直觉处理易导致：闭区间判定令边界事件在相邻时间桶被重复统计或漏算 | 严格使用半开区间 `[start_ts, end_ts)` 归属下一桶并拒绝显式右端点越界 | `src/cloud_sku_index/flavor_stream_intake/stream_parser.py:20` | `tests/test_flavor_stream_intake.py::TestFlavorStreamIntake::test_half_open_window_boundary_assignment` |
| 并发更新乐观锁冲突拦截 | 延迟到达的旧批次尝试提交分片指针覆盖新世代；直觉处理易导致：无条件 UPDATE 令活跃分片回退或丢失已发布增量 | SQLite WAL 事务内按 `WHERE namespace=? AND lock_version=?` 校验并拒绝陈旧版本 | `src/cloud_sku_index/shard_pointer_vault/pointer_store.py:68` | `tests/test_shard_pointer_vault.py::TestShardPointerVault::test_stale_version_commit_rejected` |
| 单趟方差归约与零方差保护 | 大偏移规格（如 `1e7 + 1e-3`）或全常数规格列归一化；直觉处理易导致：`E[x^2]-E[x]^2` 灾难性抵消得负方差或常数列除零报 `NaN` | Welford 单趟在线归约并将 `eps` 置于 `sqrt(var + eps)` 内，常数列归零并打标 | `src/cloud_sku_index/az_attr_indexer/inverted_builder.py:40` | `tests/test_az_attr_indexer.py::TestAzAttrIndexer::test_welford_large_offset_no_catastrophic_cancellation` |
| 时序防穿越与折外隔离 (批次中混入超过因果水位线 `cutoff_ts` 的未来库存事件) | 提前参与历史均值与最新状态折叠导致未来信息穿越 | 在任何统计和建索引前按 `event_ts > cutoff_ts` 隔离为 `FUTURE_TS_LEAK` | `src/cloud_sku_index/flavor_stream_intake/stream_parser.py:136` | `tests/test_flavor_stream_intake.py::TestFlavorStreamIntake::test_future_timestamp_leak_invariance` |
| 空集与零正样本安全评测 | 查询命中全售罄区或冷门规格导致空命中 / 空正样本评估；直觉处理易导致：`NDCG/mAP/F1/PR-AUC` 出现 `0/0` 除零异常或返回误导高分 | 显式区分 `EMPTY_ACTIVE_RESULT` / `ALL_MATCHES_TOMBSTONED` / `EMPTY_POSITIVE_SET` 并安全归零 | `src/cloud_sku_index/spec_facet_querier/rrf_executor.py:312` | `tests/test_spec_facet_querier.py::TestSpecFacetQuerier::test_empty_positive_and_empty_retrieved_metrics_no_zero_division` |
| 多路异构分数融合与位置纠偏 | BM25 文本分与归一化规格近邻分尺度和量纲差异悬殊且存在首屏曝光偏置；直觉处理易导致：直接相加令高量纲通道垄断排序，且尾部优质机型持续受压制 | 采用 `1/(k+rank)` 尺度不变 RRF 秩融合并叠加截断 IPS 逆倾向加权纠偏 | `src/cloud_sku_index/spec_facet_querier/rrf_executor.py:146` | `tests/test_spec_facet_querier.py::TestSpecFacetQuerier::test_rrf_rank_fusion_invariant_to_channel_score_scaling` |
| 历史曝光证据权重口径与排序回执 | 热门词候选按出现次数累计会把首位位置优势当成质量优势；只按曝光位置折算又会放大小样本噪声；同会话重复查询会重复加权；世代切换失败时可能混用两代证据；样本不足时纠偏反而失真 | 系统裁定为“会话去重单元 → 中位位置截断 IPS → `alpha=n/(n+κ)` 向 1 收缩 → 充分性闸门”：次数不入权；`(session,query,sku)` 去重；显式异世代记录隔离；闸门不过则关闭纠偏并在回执写明 `decision_code` 与实际/阈值依据；回执附 sha256 与逐项权重，`verify_ranking_receipt` 可重算摘要、算术、闸门与排序 | `src/cloud_sku_index/spec_facet_querier/exposure_evidence.py:1` | `tests/test_spec_evidence_receipt.py::TestSpecEvidenceReceipt::test_sufficient_evidence_enables_correction_and_receipt_verifies`、`test_duplicate_session_rows_never_double_weight_a_model`、`test_failed_generation_switch_quarantines_foreign_evidence`、`test_insufficient_samples_disable_correction_with_basis` |
| 版本与参数变更缓存自动失效 | 上游分桶边界、RRF 参数、世代或墓碑变化后下游缓存仍陈旧复用或阶段图成环；直觉处理易导致：静默返回过期产物或图遍历死循环 | 阶段 DAG 环检测 + `sha256(code_version + upstream_config + generation + tombstone_digest)` 自动失效 | `src/cloud_sku_index/zone_rollback_guard/rollback_coordinator.py:23` | `tests/test_zone_rollback_guard.py::TestZoneRollbackGuard::test_upstream_config_change_invalidates_cached_artifact` |

## 4. 核心不变式与一致性约束

- **三账守恒与零僵尸约束**：对任意活跃世代满足 `indexed_count == active_count + tombstoned_count` 且 `served_sku_keys ∩ tombstoned_keys == ∅`（`zombie_count == 0`）。
- **入流守恒约束**：单批变更流恒满足 `total_input_count == accepted_count + future_leak_count + invalid_record_count`。
- **回滚可验证性**：每次异常批次触发回滚均通过乐观锁推进 `lock_version`、清空对应命名空间缓存、落库 `rollback_events` 并支持带 SHA-256 校验和的核验单原子落盘。
- **证据回执可核验约束**：采用历史曝光证据的每次检索都返回 `ranking_receipt`；权重只由去重会话单元的位置分布与策略超参决定（出现次数不直接入权），同一会话同一机型至多一个证据单元，异世代证据不得入权，纠偏启用与否必须与充分性闸门一致，且回执摘要可由 `verify_ranking_receipt` 独立复算通过。

## 5. 运行边界与非目标范围

- 当前版本基于单机 SQLite WAL 与本地进程内缓存，不包含跨机房分布式共识协议（如 Raft/Paxos）与外部对象存储同步。
