# 架构与核心设计 · 云资源机型规格增量索引与售罄区撤单回滚（cloud_sku_index）

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：围绕多可用区算力机型增量变更流，构建带 Welford 稳定规格归一化的属性倒排分片，通过 SQLite WAL 世代指针乐观锁、优先级裁决撤单墓碑、配置指纹驱动的原子回滚与 RRF/IPS 秩融合检索，输出零僵尸机型活跃分片与守恒核验单。
- **业务场景**：云资源调度与搜索推荐工程师在多可用区库存高频变动、局部可用区售罄与异常发布故障场景下，验证增量分片发布、防未来穿越、防僵尸机型暴露与原子回滚一致性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `多可用区机型变更流接入` | 解析算力机型变更流、校验半开预留窗并过滤未来时间戳穿越记录 | `src/cloud_sku_index/flavor_stream_intake/stream_parser.py` `src/cloud_sku_index/flavor_stream_intake/contracts.py` `src/cloud_sku_index/flavor_stream_intake/service.py` | `tests/test_flavor_stream_intake.py` |
| `属性倒排与稳定归一化` | 构建可用区与规格属性倒排分片并执行 Welford 单趟方差归一化 | `src/cloud_sku_index/az_attr_indexer/inverted_builder.py` `src/cloud_sku_index/az_attr_indexer/contracts.py` `src/cloud_sku_index/az_attr_indexer/service.py` | `tests/test_az_attr_indexer.py` |
| `售罄区撤单墓碑与 GC` | 裁决多规则优先级冲突、持久化世代绑定墓碑并按水位安全回收 | `src/cloud_sku_index/capacity_tombstone_gc/tombstone_engine.py` `src/cloud_sku_index/capacity_tombstone_gc/contracts.py` `src/cloud_sku_index/capacity_tombstone_gc/service.py` | `tests/test_capacity_tombstone_gc.py` |
| `活跃分片世代指针库` | 持久化活跃世代指针与历史快照并通过版本号乐观锁拒绝陈旧提交 | `src/cloud_sku_index/shard_pointer_vault/pointer_store.py` `src/cloud_sku_index/shard_pointer_vault/contracts.py` `src/cloud_sku_index/shard_pointer_vault/service.py` | `tests/test_shard_pointer_vault.py` |
| `异常批次原子回滚守卫` | 校验阶段 DAG 无环、基于配置指纹自动失效缓存并触发世代原子回滚 | `src/cloud_sku_index/zone_rollback_guard/rollback_coordinator.py` `src/cloud_sku_index/zone_rollback_guard/contracts.py` `src/cloud_sku_index/zone_rollback_guard/service.py` | `tests/test_zone_rollback_guard.py` |
| `活跃分片秩融合检索` | 按活跃世代指针剔除墓碑执行 BM25+规格近邻 RRF 融合、IPS 纠偏，并对历史曝光证据做会话去重、世代隔离、可靠性收缩与充分性闸门，输出可核验排序回执 | `src/cloud_sku_index/spec_facet_querier/rrf_executor.py` `src/cloud_sku_index/spec_facet_querier/exposure_evidence.py` `src/cloud_sku_index/spec_facet_querier/contracts.py` `src/cloud_sku_index/spec_facet_querier/service.py` | `tests/test_spec_facet_querier.py` `tests/test_spec_evidence_receipt.py` |
| `跨模块守恒对账台账` | 核验入流/索引/活跃/墓碑守恒与零僵尸约束并原子导出核验单 JSON | `src/cloud_sku_index/compute_index_ledger/reconcile_auditor.py` `src/cloud_sku_index/compute_index_ledger/contracts.py` `src/cloud_sku_index/compute_index_ledger/service.py` | `tests/test_compute_index_ledger.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 同一机型同时命中可用区故障、预留池保护与维护排空规则：按 `(-priority, rule_id)` 显式裁决并输出完整冲突规则集 | `src/cloud_sku_index/capacity_tombstone_gc/tombstone_engine.py:40` | `tests/test_capacity_tombstone_gc.py::TestCapacityTombstoneGc::test_multi_rule_priority_order_invariance` |
| INV-02 | 预留资源时间窗边界时刻 `ts == end` 到达：严格使用半开区间 `[start_ts, end_ts)` 归属下一桶并拒绝显式右端点越界 | `src/cloud_sku_index/flavor_stream_intake/stream_parser.py:20` | `tests/test_flavor_stream_intake.py::TestFlavorStreamIntake::test_half_open_window_boundary_assignment` |
| INV-03 | 延迟到达的旧批次尝试提交分片指针覆盖新世代：SQLite WAL 事务内按 `WHERE namespace=? AND lock_version=?` 校验并拒绝陈旧版本 | `src/cloud_sku_index/shard_pointer_vault/pointer_store.py:68` | `tests/test_shard_pointer_vault.py::TestShardPointerVault::test_stale_version_commit_rejected` |
| INV-04 | 大偏移规格（如 `1e7 + 1e-3`）或全常数规格列归一化：Welford 单趟在线归约并将 `eps` 置于 `sqrt(var + eps)` 内，常数列归零并打标 | `src/cloud_sku_index/az_attr_indexer/inverted_builder.py:40` | `tests/test_az_attr_indexer.py::TestAzAttrIndexer::test_welford_large_offset_no_catastrophic_cancellation` |
| INV-05 | 批次中混入超过因果水位线 `cutoff_ts` 的未来库存事件：在任何统计和建索引前按 `event_ts > cutoff_ts` 隔离为 `FUTURE_TS_LEAK` | `src/cloud_sku_index/flavor_stream_intake/stream_parser.py:136` | `tests/test_flavor_stream_intake.py::TestFlavorStreamIntake::test_future_timestamp_leak_invariance` |
| INV-06 | 查询命中全售罄区或冷门规格导致空命中 / 空正样本评估：显式区分 `EMPTY_ACTIVE_RESULT` / `ALL_MATCHES_TOMBSTONED` / `EMPTY_POSITIVE_SET` 并安全归零 | `src/cloud_sku_index/spec_facet_querier/rrf_executor.py:312` | `tests/test_spec_facet_querier.py::TestSpecFacetQuerier::test_empty_positive_and_empty_retrieved_metrics_no_zero_division` |
| INV-07 | BM25 文本分与归一化规格近邻分尺度和量纲差异悬殊且存在首屏曝光偏置：采用 `1/(k+rank)` 尺度不变 RRF 秩融合并叠加截断 IPS 逆倾向加权纠偏 | `src/cloud_sku_index/spec_facet_querier/rrf_executor.py:146` | `tests/test_spec_facet_querier.py::TestSpecFacetQuerier::test_rrf_rank_fusion_invariant_to_channel_score_scaling` |
| INV-08 | 上游分桶边界、RRF 参数、世代或墓碑变化后下游缓存仍陈旧复用或阶段图成环：阶段 DAG 环检测 + `sha256(code_version + upstream_config + generation + tombstone_digest)` 自动失效 | `src/cloud_sku_index/zone_rollback_guard/rollback_coordinator.py:23` | `tests/test_zone_rollback_guard.py::TestZoneRollbackGuard::test_upstream_config_change_invalidates_cached_artifact` |
| INV-09 | 历史曝光证据把位置优势误当质量、位置折算放大小样本噪声、同会话重复查询重复加权、世代切换失败混用两代证据：次数不入权；`(session,query,sku)` 去重为单元；中位位置截断 IPS 经 `alpha=n/(n+κ)` 向 1 收缩并受 `N>=min_total_units & C>=min_covered_skus` 闸门控制；显式异世代记录隔离；回执携带 sha256 与逐项权重供 `verify_ranking_receipt` 复算 | `src/cloud_sku_index/spec_facet_querier/exposure_evidence.py:1` | `tests/test_spec_evidence_receipt.py::TestSpecEvidenceReceipt::test_sufficient_evidence_enables_correction_and_receipt_verifies` 及同文件去重/世代/小样本/篡改用例 |
