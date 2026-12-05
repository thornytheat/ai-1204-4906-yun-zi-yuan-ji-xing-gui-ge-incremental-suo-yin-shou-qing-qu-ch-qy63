> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 云资源机型规格增量索引与售罄区撤单回滚（cloud_sku_index）

`cloud_sku_index` 是一个基于 Python 3.11 纯标准库与 SQLite WAL 的云算力机型规格增量索引服务。系统面向多可用区（AZ）算力调度与检索场景，接收算力机型库存与规格变更流，构建属性倒排分片并基于 Welford 单趟算法完成规格数值归一化；当特定可用区机型售罄或触发异常发布时，系统通过带优先级裁决的撤单墓碑、世代指针乐观锁与原子回滚机制消除僵尸机型，并输出可核验的守恒对账台账。

## 核心能力

- **增量变更流接入（M1 `flavor_stream_intake`）**：解析多可用区机型规格变更事件，按半开预留时间窗 `[start, end)` 分桶聚合，并基于因果水位线拦截未来时间戳穿越记录。
- **属性倒排与稳定归一化（M2 `az_attr_indexer`）**：构建可用区、规格族、标签与分桶属性倒排表，采用 Welford 单趟方差归约及 `sqrt(var + eps)` 零方差防护归一化 CPU/内存/NVMe/带宽/单价特征。
- **售罄区撤单墓碑与 GC（M3 `capacity_tombstone_gc`）**：以显式优先级裁决多规则命中冲突，将售罄撤单墓碑绑定世代号持久化到 SQLite WAL，并按保留水位安全回收历史墓碑。
- **活跃分片世代指针库（M4 `shard_pointer_vault`）**：维护活跃分片世代指针及历史快照，通过 SQLite 事务内版本号乐观锁拒绝陈旧提交覆盖。
- **异常批次原子回滚守卫（M5 `zone_rollback_guard`）**：基于售罄率与探活阈值自动触发世代回滚，具备阶段图环检测以及基于上游配置指纹的缓存自动失效机制。
- **活跃分片秩融合检索（M6 `spec_facet_querier`）**：严格按活跃世代指针并过滤墓碑执行双路（BM25 倒排 + 归一化规格向量）RRF 秩融合检索与 IPS 曝光位置纠偏，空命中或空正样本集合安全返回诊断状态码；采用历史曝光证据时，按“会话去重单元 → 中位曝光位置 → 可靠性收缩 IPS → 样本充分性闸门”的裁定口径计权（拒绝出现次数累计与无收缩位置折算），世代外证据一律隔离，并在响应中交出带 SHA-256 摘要、可独立复算核验的排序回执 `ranking_receipt`（含是否启用纠偏及依据）。
- **跨模块守恒对账台账（M7 `compute_index_ledger`）**：核验入流拆分守恒、索引/活跃/墓碑三账守恒与零僵尸机型约束，持久化对账记录并原子落盘核验单 JSON。

## 快速运行

### 1. 运行测试套件

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI

```bash
# 运行标准全链路演练（基线发布 -> 增量发布 -> 售罄撤单 -> 检索 -> 守恒核验）
PYTHONPATH=src python3 -m cloud_sku_index.cli demo

# 运行退化与故障注入演练（未来时间穿越、常数方差规格、陈旧版本乐观锁冲突、异常批次自动回滚、空命中检索）
PYTHONPATH=src python3 -m cloud_sku_index.cli degraded

# 执行单步发布、撤单、回滚或检索
PYTHONPATH=src python3 -m cloud_sku_index.cli publish --input sample_data/baseline_az_flavors.json --cutoff-ts 1764840000
PYTHONPATH=src python3 -m cloud_sku_index.cli query --text "gpu h100" --az cn-east-1a --top-k 5

# 携带历史曝光证据检索：输出含排序回执（纠偏决策、会话去重、世代隔离、逐机型权重与 sha256）
PYTHONPATH=src python3 -m cloud_sku_index.cli query --text "gpu h100" --top-k 5 \
  --session demo-session --evidence-file sample_data/exposure_evidence_hotword.json
```

排序回执可用 `verify_ranking_receipt(receipt)` 或 `POST /api/v1/query/receipt/verify` 独立核验：重算摘要、权重公式、充分性闸门一致性与最终排序。证据口径参数位于 `configs/sku_shard_policy.json` 的 `ranking.evidence_weighting`（`min_total_units=4`、`min_covered_skus=2`、`reliability_prior_strength=2.0`）；样本不足时回执明确 `correction_enabled=false` / `decision_code=INSUFFICIENT_EVIDENCE`，排序回退纯 RRF。

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m cloud_sku_index.api --host 0.0.0.0 --port 8000
```

常用接口：
- `GET /healthz`：健康检查与 SQLite WAL 状态
- `GET /routes`：路由目录
- `POST /api/v1/intake/parse`：变更流解析与半开窗校验
- `POST /api/v1/shards/publish`：增量建索引并推进活跃世代指针
- `POST /api/v1/tombstones/apply`：执行售罄区撤单规则裁决与墓碑写入
- `POST /api/v1/rollback/evaluate`：评估异常批次并执行原子回滚
- `POST /api/v1/query/facets`：按活跃指针执行 RRF 秩融合检索，响应附带可核验排序回执
- `POST /api/v1/query/exposure-evidence`：摄入世代绑定的历史曝光证据台账（SQLite WAL）
- `POST /api/v1/query/receipt/verify`：核验排序回执摘要、权重算术、闸门与排序
- `GET /api/v1/ledger/reconcile`：跨模块守恒对账与核验单查询

### 4. 容器启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18206/healthz
```

## 目录结构

- `configs/sku_shard_policy.json`：分片分桶、规则优先级、RRF/IPS、曝光证据权重裁定（会话去重/收缩/闸门）与回滚阈值策略
- `docs/SPEC.md`：数据契约、数学公式、错误码与守恒不变量规范（含 §3.5 证据权重口径与排序回执契约）
- `docs/ARCHITECTURE.md`：子系统边界、关键工程约束与回归测试索引。
- `src/cloud_sku_index/`：7 个独立领域子包、`core/` 基础设施及 `cli.py`/`api.py` 入口；M6 证据裁定与回执见 `spec_facet_querier/exposure_evidence.py`
- `tests/`：7 套模块独立单元测试、1 套 M6 证据回执专项测试与 1 套端到端集成测试
- `sample_data/`：基线目录、增量变更、退化故障批次、回滚触发批次、检索样例与热门词曝光证据样例 `exposure_evidence_hotword.json`
