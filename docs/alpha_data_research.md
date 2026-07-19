# miraclecn/alpha-data 深度审查与可执行实施方案

## 执行摘要

我对 `miraclecn/alpha-data` 的公开仓库源码、README、配置文件、测试、容器文件和文档进行了逐项审查。结论是：这个仓库**功能上是可运行的**，而且已经具备“本地 A 股数据同步 → DuckDB → 参考数据分层 → 研究库构建 → 质量审计 → 本地 Dashboard/API”这一条完整链路；但它的**工程化基线明显偏弱**，主要问题集中在四个方面：其一，没有可见的 CI/CD、CodeQL、Dependabot 与发布治理；其二，依赖与 provider 频控配置过于宽松，尤其是 Tushare 默认模板把 `calls_per_minute` 设成 `490`，与其官方按积分分层的频次限制不一致；其三，CLI 与本地 Dashboard 的可维护性和回归保护不够；其四，README 对仓库状态表达“已迁移/历史参考”，但仓库本身仍保留完整安装、运行和测试说明，这会让维护策略和使用预期发生混淆。citeturn36view0turn40view0turn19view0turn22search2turn25view3turn31view4

如果只做一轮高性价比改造，我建议按下面的顺序推进：**先补 CI/CD 与安全基线，再修正 provider/依赖治理，再做 CLI 与 Dashboard 的运行时改良，最后补容器与文档治理**。这条路线的好处是：前两步先把“不可见风险”变成“可见风险”，第三步降低后续变更成本，第四步把仓库从“能跑”提升成“可维护、可交接、可回滚”。GitHub 官方文档明确支持用 matrix workflow、依赖缓存、CodeQL 和 Dependabot 组成基础工程保障；而当前仓库根目录未见 `.github` 目录，Actions 页面也展示的是通用引导页而不是已有 workflow 运行结果，因此这是最应该先补的缺口。citeturn23search0turn23search1turn24search0turn24search3turn36view0turn15view0

本报告遵守你的假设前提：**运行环境、目标 Python/Node 版本、部署平台都未被明确指定**。因此，我没有在方案里假设某种特定云平台或容器编排器；相反，我把立即可落地的方案锚定到仓库自己已经声明的事实：`pyproject.toml` 要求 `Python >=3.11`，Dockerfile 当前使用 `python:3.12-slim`，仓库语言为 `Python 100%`。因此，建议的首版 CI matrix 是 **Python 3.11 / 3.12**，而 **Node 当前不适用**。citeturn40view0turn38view0turn36view0turn22search15turn21search0

下面这张表是我建议的交付波次。前三个波次适合直接交给 Codex 分 PR 落地；第四个波次属于**第二阶段架构拆分**，应在前三波稳定之后再做。citeturn35view1turn35view2turn35view3turn35view4turn35view5

| 波次 | 目标 | 预计工时 | 风险 |
|---|---:|---:|---|
| 工具链基线 | CI、CodeQL、Dependabot、Ruff、pytest-cov、PR 模板 | 6–8 小时 | 中 |
| 配置与运行时 | Tushare 频控、依赖版本范围、CLI 校验、Dashboard 缓存/健康检查 | 10–14 小时 | 中 |
| 交付治理 | Docker/Compose 加固、README/CHANGELOG/支持矩阵 | 4–6 小时 | 低到中 |
| 架构拆分 | 大文件拆包与兼容层 | 12–20 小时 | 高 |

## 证据基础与当前画像

从根目录和 README 来看，这个仓库的目标非常清晰：它提供一个独立的本地数据服务，覆盖本地原始数据同步、PIT 参考数据分层、`research_source.duckdb` 构建、质量审计、本地 HTML Dashboard 和 JSON Summary API。README 还给出了完整的“Basic Flow” 与 “VPA/ML Compatible Flow”，而 `docs/vpa_ml_consumer_contract.md` 又进一步明确了它与下游 VPA / ML 的边界：alpha-data 负责标准化数据与质量标记，不负责标签生成、预测、组合或回测。这一定位是合理的，说明仓库并不是 demo，而是一个有边界意识的数据底座组件。citeturn36view0turn16view0

但同时，README 的第一屏又写着该项目已迁移至 `market-loom`，当前仓库“仅作历史参考”；这与仓库下方仍然保留安装命令、完整 CLI 流程、Dashboard/API 说明之间形成了明显张力。再结合仓库根目录当前仍含 `config/`、`docs/`、`src/`、`tests/`、`Dockerfile`、`compose.yaml`、`pyproject.toml`，以及“**No releases published**”这一状态，可以判断：**代码是活的，但维护策略是模糊的**。这会直接影响用户是否应该在此仓库继续提交修复、是否应在这里做发布，以及是否应把这里当作长期依赖源。citeturn36view0

```mermaid
flowchart LR
    CLI[alpha-data-local CLI]
    RAW[output/raw.duckdb]
    REF[output/pit_reference_staging.duckdb]
    RS[output/research_source.duckdb]
    AUDIT[data quality audit]
    DASH[Dashboard /api/summary]
    DOWNSTREAM[VPA / ML consumers]

    CLI --> RAW
    CLI --> REF
    RAW --> RS
    REF --> RS
    RS --> AUDIT
    RS --> DASH
    RS --> DOWNSTREAM
```

从工程结构看，当前仓库有两个很显著的特征。第一，它已经有测试，但测试覆盖并不均衡：`test_cli_data_ingest.py` 明确声明只覆盖 `init`、`sync` 和 `audit-data` 这三个子命令；`test_local_dashboard.py` 只验证 `summarize_duckdb`、`inspect-db` 和 `export-dashboard`，并没有实打实去请求 `/api/summary` 或 `/healthz` 之类的 HTTP 端点。第二，它有几个**超大文件**：`reference_data_staging.py` 约 2740 行、`market_data_bootstrap.py` 约 1774 行、`market_data_quality.py` 约 1497 行，`data_ingest/orchestrator.py` 和 `audit.py` 也分别超过 500 行。这意味着仓库当前更像“功能已经长成的单体模块”，不是“可持续切分的可演化模块”。citeturn31view4turn37view2turn35view1turn35view2turn35view3turn35view4turn35view5

依赖和 provider 配置方面，风险更直接。`pyproject.toml` 里核心依赖 `duckdb`、`pandas`、`numpy` 全部未钉版本；可选 provider 的 `akshare`、`baostock`、`tushare` 也都未钉版本；开发依赖只有 `pytest`，缺少 lint、format、coverage、build 等最基础的开发工具。与此同时，`config/data_sources.toml` 中 Tushare 适配器的默认值是 `calls_per_minute = 490`、`calls_per_day = 0`。但 Tushare 官方中文文档显示，`120` 积分层级只有 **50 次/分钟、8000 次/天**，`2000` 积分层级是 **200 次/分钟、每个 API 10 万次/天**，`5000` 以上才接近 **500 次/分钟、常规数据不限总量**。也就是说，当前模板**默认假设用户接近高阶付费层级**，这对大量普通用户来说是危险配置。citeturn40view0turn19view0turn22search2turn22search6

Dashboard 的实现也暴露了一个明确的性能点：`summarize_duckdb()` 先从 `duckdb_tables()` 列出表，再对每一张表执行 `_table_summary()`，而 `_table_summary()` 里会再执行一次 `SELECT COUNT(*)`。在 `serve_dashboard()` 中，每次收到 GET 请求都会重新计算一次这个 summary；当前只暴露 `/` 与 `/api/summary`，没有健康检查端点，也没有 ETag 或 304 逻辑。这在小库里问题不大，但在表数和行数都上来后，会让本地仪表盘和 JSON API 的访问成本线性增加。citeturn25view0turn25view2turn25view4turn26view0turn33search0

## 优先级问题总览

| 优先级 | 问题 | 维度 | 现状证据 | 影响 |
|---|---|---|---|---|
| P0 | 缺少 CI/CD、CodeQL、Dependabot 与 PR 规范 | CI/CD / 安全 | 根目录未见 `.github`；Actions 页是通用引导页；Security and quality 显示为 0。 citeturn36view0turn15view0turn15view1 | 每次改动都依赖人工验证；供应链与静态安全问题不可见。 |
| P0 | Tushare 默认频控模板过于激进 | Provider / 性能 / 稳定性 | 模板默认 `490/min`；Tushare 官方分层频控与之不一致。 citeturn19view0turn22search2turn22search6 | 免费/中低积分用户容易触发限流、抖动甚至失败。 |
| P0 | 依赖未钉版本，开发工具链不完整 | 依赖 / 可重复性 | `pyproject.toml` 中核心依赖、provider 依赖均未钉版本，dev 只有 `pytest`。 citeturn40view0 | 复现困难；升级不可控；无法稳定做 lint / format / coverage / build。 |
| P1 | Dashboard/API 每次请求都重算库摘要 | 性能 / 运行时 | `serve_dashboard()` 每次 GET 都调用 `summarize_duckdb()`；后者会逐表 `COUNT(*)`。 citeturn25view0turn25view2turn25view4turn26view0 | 大库访问变慢；本地运维体验差。 |
| P1 | CLI 分支调度与输入校验不足 | 代码质量 / 架构 | README 暴露多命令；现有 CLI 集成测试只声明覆盖 `init/sync/audit-data`。 citeturn36view0turn31view4 | 命令持续增长后更难维护；日期/列表参数的错误更晚暴露。 |
| P1 | 测试缺口集中在 HTTP 路由和新增命令 | 测试 | `test_local_dashboard.py` 未请求真实 HTTP 路由；CLI 测试未覆盖 `build-reference-staging-db`、`audit-market-data-quality`、`export-normalized-bars`、`serve`。 citeturn37view2turn37view3turn31view0turn31view1turn31view2turn31view3 | 回归风险主要落在“用户真正会用的命令”和“容器/本地服务入口”。 |
| P1 | 容器以 root 运行，Compose 没有 healthcheck/restart | 安全 / 交付 | Dockerfile 无 `USER`，并使用 editable install；Compose 只有端口、volume 和 command。 citeturn38view0turn39view0 | 运行时最小权限不足；本地部署与巡检能力弱。 |
| P1 | README 状态模糊，且没有 release / changelog 策略 | 文档 / 发布治理 | README 同时说“已迁移/历史参考”又提供完整安装运行说明；仓库无 releases。 citeturn36view0 | 使用者不清楚是否应继续依赖本仓库、是否应在此提交生产修复。 |
| P2 | 大模块需要阶段性拆分 | 架构 | 三个核心文件已超过 1400～2700 行。 citeturn35view1turn35view2turn35view3 | 未来改动冲突频发；局部重构成本高；新成员上手慢。 |

## 可直接由 Codex 应用的实施方案

### 基线 CI/CD 与安全治理

当前仓库没有可见的 workflow 文件，而 GitHub 官方文档明确建议用 matrix strategy 覆盖多版本运行时，用 dependency cache 提升 CI 速度；GitHub 还提供 Dependabot version updates 和 CodeQL 作为依赖与代码安全基线。对这个仓库来说，**先把自动检查跑起来**，比先做任何业务重构都更划算。citeturn23search0turn23search1turn24search0turn24search2turn24search3turn36view0turn15view0

| 项目 | 内容 |
|---|---|
| 影响文件 | `.github/workflows/ci.yml`、`.github/workflows/codeql.yml`、`.github/dependabot.yml`、`.github/PULL_REQUEST_TEMPLATE.md` |
| 预计工时 | 6–8 小时 |
| 风险 | 中 |
| 回滚标准 | 若 CI 在不改业务代码的前提下造成大面积红灯且短时间内无法修复，则先仅保留 `pytest + build`，把 `ruff` 和 `CodeQL` 分两步启用。 |

**建议 patch：新增 CI workflow**

```yaml
# .github/workflows/ci.yml
name: ci

on:
  pull_request:
  push:
    branches: ["main"]

permissions:
  contents: read

jobs:
  lint-test-build:
    runs-on: ubuntu-latest
    strategy:
      fail-fast: false
      matrix:
        python-version: ["3.11", "3.12"]

    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Setup Python
        uses: actions/setup-python@v5
        with:
          python-version: ${{ matrix.python-version }}
          cache: pip

      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          python -m pip install build
          python -m pip install -e ".[providers,dev]"

      - name: Ruff lint
        run: ruff check .

      - name: Ruff format check
        run: ruff format --check .

      - name: Unit and integration tests
        run: pytest -m "not smoke"

      - name: Smoke tests
        if: matrix.python-version == '3.11'
        run: pytest -m smoke

      - name: Build package
        run: python -m build

      - name: Upload dist artifact
        if: matrix.python-version == '3.11'
        uses: actions/upload-artifact@v4
        with:
          name: dist
          path: dist/*
```

**建议 patch：新增 CodeQL workflow**

```yaml
# .github/workflows/codeql.yml
name: codeql

on:
  push:
    branches: ["main"]
  pull_request:
  schedule:
    - cron: "23 2 * * 1"

permissions:
  contents: read
  security-events: write

jobs:
  analyze:
    runs-on: ubuntu-latest
    strategy:
      fail-fast: false
      matrix:
        language: ["python"]

    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
          cache: pip

      - name: Install runtime
        run: |
          python -m pip install --upgrade pip
          python -m pip install -e ".[providers,dev]"

      - name: Initialize CodeQL
        uses: github/codeql-action/init@v4
        with:
          languages: ${{ matrix.language }}
          queries: security-extended,security-and-quality

      - name: Analyze
        uses: github/codeql-action/analyze@v4
```

**建议 patch：新增 Dependabot 配置**

```yaml
# .github/dependabot.yml
version: 2

updates:
  - package-ecosystem: "pip"
    directory: "/"
    schedule:
      interval: "weekly"
    groups:
      runtime-core:
        patterns:
          - "duckdb"
          - "pandas"
          - "numpy"
      providers:
        patterns:
          - "akshare"
          - "baostock"
          - "tushare"
      dev-tools:
        patterns:
          - "pytest*"
          - "ruff"
          - "build"

  - package-ecosystem: "github-actions"
    directory: "/"
    schedule:
      interval: "weekly"
```

**建议 patch：新增 PR 模板**

```md
<!-- .github/PULL_REQUEST_TEMPLATE.md -->
## 摘要

## 背景与动机

## 变更清单
- [ ] 代码
- [ ] 测试
- [ ] 文档
- [ ] CI / 安全
- [ ] 容器 / 部署

## 风险评估
- 影响范围：
- 主要风险：
- 回滚方法：

## 验证方式
- [ ] `ruff check .`
- [ ] `ruff format --check .`
- [ ] `pytest -m "not smoke"`
- [ ] `pytest -m smoke`
- [ ] `python -m build`

## Provider / 数据源注意事项
- [ ] 不需要 secrets
- [ ] 需要本地 `.env`
- [ ] 需要 Tushare / AKShare / BaoStock 验证

## 结果截图 / 输出样例
```

**需要新增的验证**：把 CI 本身当作第一层回归门禁；在首个启用 PR 中暂不设置全仓覆盖率硬阈值，只要求生成 `coverage.xml` 并上传工件。这样能先看到真实 coverage 基线，再决定阈值，不会因为“阈值拍脑袋”让首轮接入失败。pytest 官方文档强调测试布局、严格模式与可重复执行的集成实践；GitHub Actions 官方文档则建议用 cache 与 matrix 来做多版本验证。citeturn20search0turn20search4turn23search0turn23search1

### Provider 频控与依赖治理

这一项是我认为最值得立即修的“配置层 bug”。当前 `config/data_sources.toml` 把 Tushare 默认设为 `490/min`、`0/day`，但 Tushare 官方中文文档的频次权限表清楚写着：`120` 积分仅 `50/min, 8000/day`，`2000` 积分是 `200/min`，`5000` 以上才接近 `500/min` 且常规数据无总量限制。也就是说，当前默认模板实际上把**高阶账户的速率写成了所有人的默认值**。同时，`pyproject.toml` 中核心/可选依赖全未钉版本，而 pandas 3.0 与 NumPy 2.x 官方都提醒存在迁移面：pandas 官方建议**先升级到 2.3 并清理告警，再进 3.0**；NumPy 官方则明确指出 2.0 带来 ABI 与 API 破坏性变化。citeturn19view0turn22search2turn22search6turn40view0turn34search0turn34search1turn34search3

| 项目 | 内容 |
|---|---|
| 影响文件 | `config/data_sources.toml`、`src/alpha_data_local/data_ingest/config_models.py`、`pyproject.toml`、`.gitignore`、`tests/test_config_models.py` |
| 预计工时 | 5–7 小时 |
| 风险 | 中 |
| 回滚标准 | 如果 provider 真实调用中出现兼容问题，先保留“频控校验 + 版本范围”两项；把更激进的依赖升级拆成单独 PR。 |

先给出依赖建议。由于运行环境和下游调用场景未指定，我建议主线先用**“有上界的版本范围 + Dependabot”**，而不是立即引入新的 lock 工具链；这比“完全不钉版本”更可控，也比“仓促引入 lockfile”更少环境争议。PyPA 对 `pyproject.toml`、依赖声明和 dependency groups 的说明，都支持把项目配置集中到 `pyproject.toml`；Ruff 官方也支持直接从 `pyproject.toml` 读取配置。citeturn20search3turn20search5turn20search9turn32search2turn32search6

| 包 | 仓库现状 | 观察到的最新版 | 主线建议 | 兼容性说明 |
|---|---|---:|---|---|
| duckdb | 未钉版本 | 1.5.3 citeturn21search0 | `>=1.3,<1.6` | 1.5.3 已提供 cp311/cp312 wheel，可作为 3.11/3.12 matrix 的稳定上界。 citeturn21search0 |
| pandas | 未钉版本 | 3.0.3 citeturn21search1 | 主线先 `>=2.3,<3.0` | pandas 官方建议先升级到 2.3 并清理告警后再进 3.0；3.0 默认字符串 dtype 已变化。 citeturn34search0turn34search18 |
| numpy | 未钉版本 | 2.4.6 citeturn21search2 | `>=2.0,<2.5` | NumPy 2.x 有迁移面，需让 CI 兜底；若 provider 链不绿，再临时回退到 1.26 线。 citeturn34search1turn34search3 |
| akshare | 未钉版本 | 1.18.64 citeturn21search3 | `>=1.18,<1.19` | AKShare 文档注明支持 Python 3.9+，并特别说明“最佳支持 Python 3.12 及以上”。 citeturn22search15turn22search7 |
| tushare | 未钉版本 | 1.4.29 citeturn22search0 | `>=1.4,<1.5` | 接口权限与频次受积分层级约束，不能只靠“高桶速率”假设。 citeturn22search2turn22search6 |
| baostock | 未钉版本 | 0.9.2 citeturn22search1 | `>=0.9,<0.10` | 作为 fallback 时保持小范围版本更稳。 citeturn22search1 |

**建议 patch：修正 Tushare 默认模板**

```diff
--- a/config/data_sources.toml
+++ b/config/data_sources.toml
@@
 [adapter.tushare]
 enabled = true
-calls_per_minute = 490 # leave headroom under Tushare 500/min cap
-calls_per_day = 0 # 0 = unlimited
+credit_tier = 120
+calls_per_minute = 50   # Tushare 120 分层默认上限
+calls_per_day = 8000    # Tushare 120 分层默认上限
+# 2000 分层可改为:
+# credit_tier = 2000
+# calls_per_minute = 200
+# calls_per_day = 100000
+# 5000 分层可改为:
+# credit_tier = 5000
+# calls_per_minute = 490   # 给 500/min 留 10 次余量
+# calls_per_day = 0        # 常规数据可视为不设总上限
```

**建议 patch：在配置模型中做显式校验**

```diff
--- a/src/alpha_data_local/data_ingest/config_models.py
+++ b/src/alpha_data_local/data_ingest/config_models.py
@@
 _VALID_CREDIT_TIERS: frozenset[int] = frozenset({120, 2000, 5000})
+_TUSHARE_RATE_LIMITS: dict[int, tuple[int, int]] = {
+    120: (50, 8000),
+    2000: (200, 100000),
+    5000: (500, 0),
+}

 @dataclass(frozen=True, slots=True)
 class AdapterConfig:
     enabled: bool
     calls_per_minute: int
     calls_per_day: int = 0
+    credit_tier: int | None = None

@@
 def load_data_sources_config(path: Path) -> DataSourcesConfig:
@@
-        calls_per_minute = int(adapter_raw.get("calls_per_minute", 60))
-        calls_per_day = int(adapter_raw.get("calls_per_day", 0))
+        calls_per_minute = int(adapter_raw.get("calls_per_minute", 60))
+        calls_per_day = int(adapter_raw.get("calls_per_day", 0))
+        credit_tier_raw = adapter_raw.get("credit_tier")
+        credit_tier = None if credit_tier_raw is None else int(credit_tier_raw)
+
+        if credit_tier is not None and credit_tier not in _VALID_CREDIT_TIERS:
+            raise ValueError(
+                f"adapter.{adapter_name}.credit_tier must be one of "
+                f"{sorted(_VALID_CREDIT_TIERS)}, got {credit_tier}"
+            )
+
+        if adapter_name == "tushare" and credit_tier is not None:
+            max_rpm, max_daily = _TUSHARE_RATE_LIMITS[credit_tier]
+            if calls_per_minute > max_rpm:
+                raise ValueError(
+                    f"adapter.tushare.calls_per_minute={calls_per_minute} exceeds "
+                    f"official cap {max_rpm}/min for credit_tier={credit_tier}"
+                )
+            if max_daily > 0 and calls_per_day > max_daily:
+                raise ValueError(
+                    f"adapter.tushare.calls_per_day={calls_per_day} exceeds "
+                    f"official cap {max_daily}/day for credit_tier={credit_tier}"
+                )

-        adapters[adapter_name] = AdapterConfig(
+        adapters[adapter_name] = AdapterConfig(
             enabled=enabled,
             calls_per_minute=calls_per_minute,
             calls_per_day=calls_per_day,
+            credit_tier=credit_tier,
         )
```

**建议 patch：补全依赖与工具链配置**

```diff
--- a/pyproject.toml
+++ b/pyproject.toml
@@
 dependencies = [
-  "duckdb",
-  "pandas",
-  "numpy",
+  "duckdb>=1.3,<1.6",
+  "pandas>=2.3,<3.0",
+  "numpy>=2.0,<2.5",
 ]
@@
 providers = [
-  "akshare",
-  "baostock",
-  "tushare",
+  "akshare>=1.18,<1.19",
+  "baostock>=0.9,<0.10",
+  "tushare>=1.4,<1.5",
 ]
 dev = [
-  "pytest",
+  "pytest>=8.3,<9",
+  "pytest-cov>=6,<7",
+  "ruff>=0.13,<0.15",
+  "build>=1.2,<2",
 ]
@@
 [tool.pytest.ini_options]
 testpaths = ["tests"]
+addopts = "-ra --strict-markers --strict-config --cov=alpha_data_local --cov-report=term-missing --cov-report=xml"
 markers = [
   "smoke: end-to-end smoke tests for the data ingestion pipeline",
 ]
+
+[tool.coverage.run]
+branch = true
+source = ["alpha_data_local"]
+
+[tool.ruff]
+line-length = 100
+target-version = "py311"
+src = ["src", "tests"]
+
+[tool.ruff.lint]
+select = ["E", "F", "I", "B", "UP", "PT", "RUF"]
+ignore = ["E501"]
+
+[tool.ruff.lint.isort]
+known-first-party = ["alpha_data_local"]
+
+[tool.ruff.format]
+quote-style = "double"
+indent-style = "space"
```

**建议 patch：扩展 `.gitignore` 以匹配新工具**

```diff
--- a/.gitignore
+++ b/.gitignore
@@
 .pytest_cache/
+.ruff_cache/
+.coverage
+coverage.xml
 *.egg-info/
 output/
 dist/
 build/
```

**建议 patch：新增配置模型回归测试**

```python
# tests/test_config_models.py
from pathlib import Path

import pytest

from alpha_data_local.data_ingest.config_models import load_data_sources_config


def test_tushare_credit_120_rejects_excessive_rate_limit(tmp_path: Path) -> None:
    cfg = tmp_path / "data_sources.toml"
    cfg.write_text(
        """
schema_version = 1

[adapter.tushare]
enabled = true
credit_tier = 120
calls_per_minute = 490
calls_per_day = 8000
        """.strip()
        + "\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="official cap 50/min"):
        load_data_sources_config(cfg)
```

**迁移说明**：主线先停在 pandas 2.3 线，保证没有 deprecation warning 再开 `pandas-3-migration` 分支；NumPy 2.x 则交给 CI matrix 兜底，如果某个 provider 生态链在 2.x 下不绿，就临时下调到 1.26 线，不要把两个大版本迁移一次性压进同一个 PR。pandas 和 NumPy 官方都明确说明了其迁移面，因此这一步要有意识地分支推进。citeturn34search0turn34search1turn34search3turn34search18

### CLI 调度与输入校验重构

CLI 是这个仓库的第一入口，但当前仓库对外暴露的命令越来越多，测试却主要覆盖 `init`、`sync`、`audit-data`。这意味着“命令扩张速度”正在超过“入口层治理速度”。我建议先做一个**低风险但很值钱**的改造：把 `main()` 内部的命令分发改成 handler map，同时补上日期格式与日期区间校验、CSV 参数归一化。这样既能提升可读性，也能让测试更容易直打 handler 或直打 CLI。README 已明确暴露了 `build-reference-staging-db`、`check-research-source-contract`、`audit-market-data-quality`、`export-normalized-bars`、`serve` 等命令，而当前 CLI 集成测试没有覆盖它们。citeturn36view0turn31view4turn31view0turn31view1turn31view2turn31view3

| 项目 | 内容 |
|---|---|
| 影响文件 | `src/alpha_data_local/cli.py`、`tests/test_cli_validation.py`、`tests/test_cli_data_ingest.py` |
| 预计工时 | 4–6 小时 |
| 风险 | 低到中 |
| 回滚标准 | 如果重构导致任何已有子命令行为变化，则仅保留输入校验 helper，把 handler-map 拆分延后。 |

**建议 patch：为 `cli.py` 增加校验 helper 与 handler map**

```diff
--- a/src/alpha_data_local/cli.py
+++ b/src/alpha_data_local/cli.py
@@
+import re
@@
+_YYYYMMDD_RE = re.compile(r"^\d{8}$")
+
+
+def _validate_yyyymmdd(option: str, value: str | None) -> str | None:
+    if value is None:
+        return None
+    if not _YYYYMMDD_RE.fullmatch(value):
+        raise SystemExit(f"{option} must be YYYYMMDD, got: {value}")
+    return value
+
+
+def _validate_window(
+    start_option: str,
+    start_value: str | None,
+    end_option: str,
+    end_value: str | None,
+) -> None:
+    if start_value and end_value and start_value > end_value:
+        raise SystemExit(
+            f"{start_option} ({start_value}) must be <= {end_option} ({end_value})"
+        )
+
+
+def _csv_set(value: str | None) -> set[str] | None:
+    if not value:
+        return None
+    items = {item.strip() for item in value.split(",") if item.strip()}
+    return items or None
+
+
+def _handle_sync(args: argparse.Namespace) -> int:
+    since = _validate_yyyymmdd("--since", getattr(args, "since", None))
+    until = _validate_yyyymmdd("--until", getattr(args, "until", None))
+    _validate_window("--since", since, "--until", until)
+
+    config = load_data_sources_config(Path(args.config))
+    report = sync(
+        raw_db_path=Path(args.raw_db),
+        config=config,
+        only=_csv_set(getattr(args, "only", None)),
+        reset=_csv_set(getattr(args, "reset", None)),
+        since=since,
+        until=until,
+        dry_run=bool(getattr(args, "dry_run", False)),
+    )
+    print(json.dumps(asdict(report), ensure_ascii=False, indent=2, default=str))
+    return 0
+
+
+def _handle_serve(args: argparse.Namespace) -> int:
+    serve_dashboard(
+        db_path=Path(args.db),
+        host=args.host,
+        port=int(args.port),
+    )
+    return 0
+
+
+def _handle_inspect_db(args: argparse.Namespace) -> int:
+    payload = summarize_duckdb(Path(args.db))
+    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
+    return 0
@@
 def main(argv: list[str] | None = None) -> int:
     args = _parse_args(argv)
-    # long if/elif command dispatch
+    handlers: dict[str, Callable[[argparse.Namespace], int]] = {
+        "sync": _handle_sync,
+        "serve": _handle_serve,
+        "inspect-db": _handle_inspect_db,
+        "export-dashboard": _handle_export_dashboard,
+        "audit-data": _handle_audit_data,
+        "build-reference-staging-db": _handle_build_reference_staging_db,
+        "build-research-source-db": _handle_build_research_source_db,
+        "check-research-source-contract": _handle_check_research_source_contract,
+        "audit-market-data-quality": _handle_audit_market_data_quality,
+        "export-normalized-bars": _handle_export_normalized_bars,
+        "init": _handle_init,
+    }
+
+    handler = handlers.get(args.command)
+    if handler is None:
+        raise SystemExit(f"unsupported command: {args.command}")
+    return handler(args)
```

**建议 patch：增加 CLI 验证测试**

```python
# tests/test_cli_validation.py
from __future__ import annotations

from pathlib import Path

import pytest

from alpha_data_local.cli import main


def test_sync_rejects_invalid_since_format(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match="--since must be YYYYMMDD"):
        main(
            [
                "sync",
                "--config",
                str(tmp_path / "data_sources.toml"),
                "--raw-db",
                str(tmp_path / "raw.duckdb"),
                "--since",
                "2024-01-01",
            ]
        )


def test_sync_rejects_inverted_date_window(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match="must be <="):
        main(
            [
                "sync",
                "--config",
                str(tmp_path / "data_sources.toml"),
                "--raw-db",
                str(tmp_path / "raw.duckdb"),
                "--since",
                "20250102",
                "--until",
                "20240101",
            ]
        )
```

**建议补充的集成测试**：在 `tests/test_cli_data_ingest.py` 中再补 3 个轻量级用例，不触发真实 provider 网络调用，只验证命令入口可以正确工作：一是 `inspect-db` 非空输出；二是 `serve --help` 能成功返回；三是 `build-reference-staging-db --help`、`audit-market-data-quality --help`、`export-normalized-bars --help` 不崩。这样能把“命令名还在，但 parser 不可用”的回归尽早挡住。当前测试文件的覆盖重点明显还停留在较早的子命令集合。citeturn31view4turn37view2

### 仪表盘性能与 HTTP 健壮性

这块是一个很适合“小改动换大收益”的区域。当前 `serve_dashboard()` 每次 GET 都会执行 `summarize_duckdb(db)`；而 `summarize_duckdb()` 会先列出所有表、再逐表取行数和列信息。对用户来说，这表现为“本地仪表盘每打开一次就重新扫一遍库”；对测试来说，则表现为“很难在不真正起服务的前提下验证 HTTP 行为”。我建议同时做三件事：**基于文件 mtime/size 做进程内缓存、增加 `/healthz`、加入 ETag/304**，并把 server 构建抽成 `make_dashboard_server()`，让测试可以用端口 `0` 起一个真服务再关掉。citeturn25view0turn25view2turn25view4turn26view0

| 项目 | 内容 |
|---|---|
| 影响文件 | `src/alpha_data_local/db_summary.py`、`src/alpha_data_local/dashboard.py`、`tests/test_dashboard_http.py` |
| 预计工时 | 5–7 小时 |
| 风险 | 中 |
| 回滚标准 | 如缓存导致展示数据陈旧或测试出现竞态，先回退缓存，仅保留 `/healthz` 与 `make_dashboard_server()`。 |

**建议 patch：给 `db_summary.py` 加缓存**

```diff
--- a/src/alpha_data_local/db_summary.py
+++ b/src/alpha_data_local/db_summary.py
@@
+from copy import deepcopy
+from dataclasses import dataclass
+from threading import RLock
@@
+@dataclass(frozen=True, slots=True)
+class _SummaryCacheKey:
+    path: str
+    mtime_ns: int
+    size: int
+
+
+_SUMMARY_CACHE: dict[_SummaryCacheKey, dict[str, Any]] = {}
+_SUMMARY_CACHE_LOCK = RLock()
+
+
+def _cache_key(path: Path) -> _SummaryCacheKey:
+    stat = path.stat()
+    return _SummaryCacheKey(
+        path=str(path.resolve()),
+        mtime_ns=stat.st_mtime_ns,
+        size=stat.st_size,
+    )
+
 
-def summarize_duckdb(db_path: str | Path) -> dict[str, Any]:
+def summarize_duckdb(db_path: str | Path, *, use_cache: bool = True) -> dict[str, Any]:
@@
-    conn = duckdb.connect(str(path), read_only=True)
+    if use_cache:
+        key = _cache_key(path)
+        with _SUMMARY_CACHE_LOCK:
+            cached = _SUMMARY_CACHE.get(key)
+            if cached is not None:
+                return deepcopy(cached)
+
+    conn = duckdb.connect(str(path), read_only=True)
@@
-    return {
+    result = {
         "database_path": str(path),
         "exists": True,
         "table_count": len(tables),
         "total_rows": sum(int(table["row_count"]) for table in tables),
         "tables": tables,
     }
+    if use_cache:
+        with _SUMMARY_CACHE_LOCK:
+            _SUMMARY_CACHE.clear()
+            _SUMMARY_CACHE[key] = deepcopy(result)
+    return result
```

**建议 patch：给 `dashboard.py` 加健康检查、ETag 与可测试的 server factory**

```diff
--- a/src/alpha_data_local/dashboard.py
+++ b/src/alpha_data_local/dashboard.py
@@
+import hashlib
 import json
@@
-from urllib.parse import urlparse
+from urllib.parse import parse_qs, urlparse
@@
 from .db_summary import summarize_duckdb
+
+
+def _etag_for_summary(summary: dict[str, Any]) -> str:
+    payload = json.dumps(summary, ensure_ascii=False, sort_keys=True).encode("utf-8")
+    return '"' + hashlib.sha256(payload).hexdigest() + '"'
+
+
+def make_dashboard_server(
+    db_path: str | Path,
+    *,
+    host: str,
+    port: int,
+) -> ThreadingHTTPServer:
+    db = Path(db_path)
+
+    class Handler(BaseHTTPRequestHandler):
+        def do_GET(self) -> None:  # noqa: N802
+            parsed = urlparse(self.path)
+            query = parse_qs(parsed.query)
+
+            if parsed.path == "/healthz":
+                self._send_json({"ok": True, "db_exists": db.exists()})
+                return
+
+            summary = summarize_duckdb(db, use_cache=query.get("refresh") != ["1"])
+            etag = _etag_for_summary(summary)
+
+            if self.headers.get("If-None-Match") == etag:
+                self.send_response(304)
+                self.send_header("ETag", etag)
+                self.send_header("Cache-Control", "no-cache")
+                self.end_headers()
+                return
+
+            if parsed.path == "/api/summary":
+                self._send_json(summary, etag=etag)
+                return
+
+            if parsed.path in {"", "/"}:
+                self._send_html(build_dashboard_html(summary), etag=etag)
+                return
+
+            self.send_error(404)
+
+        def log_message(self, format: str, *args: object) -> None:
+            return
+
+        def _send_html(self, body: str, *, etag: str | None = None) -> None:
+            data = body.encode("utf-8")
+            self.send_response(200)
+            self.send_header("Content-Type", "text/html; charset=utf-8")
+            self.send_header("Content-Length", str(len(data)))
+            self.send_header("Cache-Control", "no-cache")
+            if etag is not None:
+                self.send_header("ETag", etag)
+            self.end_headers()
+            self.wfile.write(data)
+
+        def _send_json(self, payload: dict[str, Any], *, etag: str | None = None) -> None:
+            data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
+            self.send_response(200)
+            self.send_header("Content-Type", "application/json; charset=utf-8")
+            self.send_header("Content-Length", str(len(data)))
+            self.send_header("Cache-Control", "no-cache")
+            if etag is not None:
+                self.send_header("ETag", etag)
+            self.end_headers()
+            self.wfile.write(data)
+
+    return ThreadingHTTPServer((host, port), Handler)
@@
 def serve_dashboard(db_path: str | Path, *, host: str, port: int) -> None:
-    db = Path(db_path)
-    class Handler(BaseHTTPRequestHandler):
-        ...
-    ThreadingHTTPServer((host, port), Handler).serve_forever()
+    make_dashboard_server(db_path, host=host, port=port).serve_forever()
```

**建议 patch：增加真实 HTTP 端点测试**

```python
# tests/test_dashboard_http.py
from __future__ import annotations

import json
import threading
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import duckdb

from alpha_data_local.dashboard import make_dashboard_server


def _make_demo_db(path: Path) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute("CREATE TABLE raw_daily_basic (ts_code VARCHAR, trade_date VARCHAR)")
        conn.execute("INSERT INTO raw_daily_basic VALUES ('000001.SZ', '20260105')")
    finally:
        conn.close()


def test_dashboard_healthz_and_etag(tmp_path: Path) -> None:
    db_path = tmp_path / "research_source.duckdb"
    _make_demo_db(db_path)

    server = make_dashboard_server(db_path, host="127.0.0.1", port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        base = f"http://127.0.0.1:{server.server_port}"

        with urlopen(f"{base}/healthz", timeout=2) as resp:
            payload = json.load(resp)
            assert payload["ok"] is True
            assert payload["db_exists"] is True

        with urlopen(f"{base}/api/summary", timeout=2) as resp:
            etag = resp.headers["ETag"]
            payload = json.load(resp)
            assert payload["table_count"] == 1

        req = Request(f"{base}/api/summary", headers={"If-None-Match": etag})
        try:
            urlopen(req, timeout=2)
            raise AssertionError("Expected 304")
        except HTTPError as exc:
            assert exc.code == 304
    finally:
        server.shutdown()
        server.server_close()
```

**回归收益**：这组改动不会改变公开 API URL，只是把现有行为做了缓存和协议增强；而一旦 `make_dashboard_server()` 存在，后续你要做 Basic Auth、只读模式、静态资源拆分、甚至 Prometheus 指标，都能以更低成本演进。citeturn25view4turn26view0

### 测试补洞与回归门禁

当前仓库并非“没测试”，而是“测试已经开始有结构，但还没有覆盖最该挡回归的入口”。`pyproject.toml` 目前只配置了 `testpaths` 和一个 `smoke` marker；CLI 测试文件专注于 `init/sync/audit-data`；Dashboard 测试文件只验证离线函数和导出 HTML。下一步不该盲目追求覆盖率数字，而应该追求**入口层的 lossless regression**：配置解析、CLI 参数校验、HTTP 端点、容器启动。pytest 文档强调严格模式、fixture 复用和集成测试组织方式，正好适合这里。citeturn40view0turn31view4turn37view2turn20search4turn20search6

| 项目 | 内容 |
|---|---|
| 影响文件 | `tests/test_config_models.py`、`tests/test_cli_validation.py`、`tests/test_dashboard_http.py`、`tests/test_cli_data_ingest.py` |
| 预计工时 | 4–6 小时 |
| 风险 | 低 |
| 回滚标准 | 若 smoke 测试引入外部网络不稳定，则把 provider 相关测试降为 opt-in，仅保留本地 DB/HTTP/CLI 回归。 |

**建议的测试新增清单**

| 测试类型 | 新增用例 | 目标 |
|---|---|---|
| 单元测试 | Tushare tier 校验 | 防止模板回到错误的高频默认值 |
| 单元测试 | 日期格式 / 日期区间 | 防止 CLI 输入脏值晚失败 |
| 集成测试 | `/healthz`、`/api/summary`、ETag 304 | 把 HTTP 行为纳入回归 |
| 集成测试 | `inspect-db`、`export-dashboard`、`serve` 参数路径 | 保证用户可见命令一直可用 |
| smoke | `docker build` + run + curl `/healthz` | 保证容器交付可用 |

我建议把测试门禁分两层。第一层是 PR 必跑：`ruff check`、`ruff format --check`、`pytest -m "not smoke"`、`python -m build`。第二层是单 runner smoke：`pytest -m smoke`、`docker build`、容器健康检查。这样既能控制 CI 时长，又能把最核心的运行时契约纳入自动回归。GitHub 官方也明确建议把 build/test 自动化部署到 Actions，而不是依赖人工本地执行。citeturn23search9turn23search24

### 容器、文档与发布治理

Dockerfile 当前只有 9 行有效逻辑：以 `python:3.12-slim` 为基底、editable install、暴露 8765、默认运行 `serve`。Compose 文件同样只定义了 build、端口、volume 和 command，没有 `healthcheck`、`restart`、`init` 或最小权限设置。与此同时，README 顶部对仓库状态的表述是模糊的，仓库也没有 release/changelog 策略。对一个已经能运行数据服务的仓库来说，这意味着“代码功能已经有了，但交付治理还停在个人项目阶段”。citeturn38view0turn39view0turn36view0

| 项目 | 内容 |
|---|---|
| 影响文件 | `Dockerfile`、`compose.yaml`、`README.md`、`CHANGELOG.md` |
| 预计工时 | 4–6 小时 |
| 风险 | 低到中 |
| 回滚标准 | 若 healthcheck 成为本地开发阻碍，则保留 Dockerfile 非 root 改造，移除 compose `healthcheck`。 |

**建议 patch：硬化 Dockerfile**

```diff
--- a/Dockerfile
+++ b/Dockerfile
@@
-FROM python:3.12-slim
-
-ENV PYTHONDONTWRITEBYTECODE=1
-ENV PYTHONUNBUFFERED=1
+FROM python:3.12-slim
+
+ENV PYTHONDONTWRITEBYTECODE=1 \
+    PYTHONUNBUFFERED=1 \
+    PIP_NO_CACHE_DIR=1 \
+    PIP_DISABLE_PIP_VERSION_CHECK=1
 
 WORKDIR /app
+RUN addgroup --system app && adduser --system --ingroup app app
 COPY pyproject.toml README.md ./
 COPY src ./src
-RUN pip install --no-cache-dir -e ".[providers]"
+RUN python -m pip install --upgrade pip && \
+    python -m pip install ".[providers]"
+RUN mkdir -p /data && chown -R app:app /app /data
+USER app
 EXPOSE 8765
+HEALTHCHECK --interval=30s --timeout=3s --retries=3 CMD python - <<'PY'
+import json
+import urllib.request
+
+with urllib.request.urlopen("http://127.0.0.1:8765/healthz", timeout=2) as resp:
+    payload = json.load(resp)
+assert payload["ok"] is True
+PY
 CMD ["alpha-data-local", "serve", "--db", "/data/research_source.duckdb", "--host", "0.0.0.0", "--port", "8765"]
```

**建议 patch：增强 Compose**

```diff
--- a/compose.yaml
+++ b/compose.yaml
@@
 services:
   alpha-data-local:
     build: .
+    init: true
+    restart: unless-stopped
     ports:
       - "8765:8765"
     volumes:
       - ./output:/data
+    security_opt:
+      - no-new-privileges:true
+    healthcheck:
+      test:
+        [
+          "CMD",
+          "python",
+          "-c",
+          "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8765/healthz', timeout=2)"
+        ]
+      interval: 30s
+      timeout: 3s
+      retries: 3
+      start_period: 10s
     command:
       - alpha-data-local
       - serve
       - --db
       - /data/research_source.duckdb
       - --host
       - 0.0.0.0
       - --port
       - "8765"
```

**建议 patch：重写 README 顶部状态说明**

```diff
--- a/README.md
+++ b/README.md
@@
-# Moved
-
-The open-source data-foundation version of this project is now maintained as Market Loom:
-...
-This repository is kept for historical reference.
+# alpha-data-local
+
+> Maintenance status
+>
+> This repository remains runnable for the standalone local ingestion /
+> DuckDB / audit / dashboard workflow.
+>
+> Market Loom is the broader successor project. This repository is retained
+> for compatibility fixes, provider updates, and local-only workflows.
+
+## Supported runtime
+
+- Python: 3.11 / 3.12
+- Docker base image: python:3.12-slim
+- Deployment platform: unspecified
+
+## Development quickstart
+
+```bash
+python -m pip install -U pip
+python -m pip install -e ".[providers,dev]"
+ruff check .
+ruff format --check .
+pytest -m "not smoke"
+```
+
+## Release and change policy
+
+- Changes are documented in `CHANGELOG.md`
+- CI must be green before release tagging
+- Provider-rate changes must mention Tushare / AKShare / BaoStock compatibility
```

**建议 patch：新增 `CHANGELOG.md`**

```md
# Changelog

All notable changes to this project will be documented in this file.

The format is based on Keep a Changelog.

## [Unreleased]

### Added
- CI baseline with lint, tests, build, CodeQL, and Dependabot
- `/healthz` endpoint for dashboard service

### Changed
- Safer Tushare default rate limits
- Version ranges for runtime and provider dependencies
- CLI input validation and command dispatch structure

### Fixed
- Dashboard repeated expensive summary recomputation

### Security
- Non-root container runtime
```

**补充说明**：`.gitignore` 目前已经忽略了 `.env`、`.venv/`、`output/`、`.pytest_cache/` 等基础项，这是对的；建议只是把 coverage/ruff 的缓存项补齐。换句话说，这一块不是“从零开始”，而是把已有的本地开发友好性补成团队协作友好性。citeturn41view0

### 大文件架构拆分路线图

这部分我建议放到**第二阶段单独做**，不要和 CI / 配置 / Dashboard / 容器改动混在一起。原因很简单：`reference_data_staging.py`、`market_data_bootstrap.py`、`market_data_quality.py` 已经非常大，但它们都处在核心数据路径上，贸然“一把梭”拆文件，很容易让第一波修复的收益被大规模重构风险抵消。最优策略是：**先稳定入口层和工具链，再做内部包化，并保留兼容层**。citeturn35view1turn35view2turn35view3

| 模块 | 当前规模 | 建议目标 | 拆分文件 | 预计工时 | 风险 |
|---|---:|---|---|---:|---|
| `reference_data_staging.py` | 2740 行 | `reference_data/` 子包 | `benchmarks.py`、`industries.py`、`market_events.py`、`build.py`、`models.py` | 8–10 小时 | 高 |
| `market_data_quality.py` | 1497 行 | `quality_report/` 子包 | `rules_tradeability.py`、`rules_adj_factor.py`、`reporting.py`、`models.py` | 6–8 小时 | 高 |
| `market_data_bootstrap.py` | 1774 行 | `bootstrap/` 子包 | `ddl.py`、`views.py`、`pipeline.py` | 6–8 小时 | 中到高 |

**建议的拆分顺序**

先拆 `market_data_quality.py`，因为它的输出型接口更明确，最适合做兼容 shim；然后拆 `market_data_bootstrap.py`；最后拆 `reference_data_staging.py`，因为它体量最大、牵涉的数据域也最广。拆分时保持原公开入口不变，例如原模块先变成 compat shim，只做 import re-export。下面这个 shim 模式可以直接给 Codex 作为起点。这个 patch 不是立即执行，而是做第二阶段样板。当前仓库的大文件规模已经足以支撑这项投入。citeturn35view1turn35view2turn35view3

```diff
--- a/src/alpha_data_local/market_data_quality.py
+++ b/src/alpha_data_local/market_data_quality.py
@@
+"""
+Compatibility shim during phased package split.
+
+Public imports remain stable while implementation moves into
+alpha_data_local.quality_report.*.
+"""
+
+from .quality_report.models import *  # noqa: F401,F403
+from .quality_report.reporting import write_market_data_quality_audit  # noqa: F401
```

**回滚标准**：只要出现任何导入路径不兼容、测试大量破裂、或者变更冲突显著上升，就立即把“包化重构”回退为“文档化重构路线图”，不要硬顶着拆。

## 测试与回归验证计划

建议把验证分成**静态检查、单元/集成、容器 smoke、provider opt-in smoke** 四层。当前仓库已经有 `tests/`、`smoke` marker、容器入口和 Dashboard/API 入口，说明它具备做这套分层验证的基础；只是这些检查还没有被统一编排。citeturn40view0turn36view0turn38view0turn39view0

| 层级 | 命令 | 目的 | 通过标准 |
|---|---|---|---|
| 静态检查 | `ruff check .` | 语法、导入顺序、常见 bug 模式 | 0 error |
| 格式检查 | `ruff format --check .` | 保持 diff 可读、减少无意义格式变动 | 0 diff |
| 单元/集成 | `pytest -m "not smoke"` | 配置解析、CLI 校验、HTTP 路由、离线 DB 汇总 | 全绿 |
| smoke | `pytest -m smoke` | 本地端到端流程可运行 | 全绿 |
| 构建 | `python -m build` | 包元数据与构建链可用 | 产出 wheel/sdist |
| 容器 | `docker build -t alpha-data-local:test .` | 镜像可构建 | 构建成功 |
| 容器健康 | `docker run ...` 后请求 `/healthz` | 入口服务可启动 | 200 + `{"ok": true}` |
| API 契约 | 请求 `/api/summary`，带 `If-None-Match` 再请求一次 | Cache/ETag 行为正确 | 首次 200，二次 304 |

我建议在 PR 模板里强制作者填写“验证方式”和“回滚方法”，在 CI 中上传 `coverage.xml` 与 `dist/*` 工件。GitHub Actions 文档对缓存、构建和测试这类工作流支持已经很完整，因此这部分不需要引入额外平台；直接在仓库内落地最合适。citeturn23search1turn23search9turn23search24

Provider 相关的真实网络 smoke 则要区别对待。因为 Tushare 的权限和频次明确绑定积分层级，AKShare/BaoStock 也可能受外部源波动影响，所以**默认 PR 不跑真实 provider 网络用例**，只跑 mock/fixture 驱动的离线测试；如果仓库维护者有 secrets 和稳定额度，可以再单独加一个手动触发或 nightly 的 opt-in workflow。这样既尊重官方频控约束，也能避免把外部网络噪声误判为代码回归。citeturn22search2turn22search6turn22search15

## 提交模板与变更日志建议

这个仓库当前没有发布记录，因此我建议把改造拆成**小 PR、可回滚、每个 PR 只做一类事情**。仓库根页面已经显示 “No releases published”，所以现在正是建立 changelog 和语义化提交习惯的好时机。citeturn36view0

**建议提交顺序**

```text
chore(ci): add lint-test-build baseline with matrix, cache, and artifacts
security(codeql): enable code scanning and dependabot updates
fix(config): validate tushare rate limits and lower template defaults
chore(deps): pin runtime/provider/dev dependency ranges
refactor(cli): add command handlers and strict date validation
perf(dashboard): cache duckdb summary and add healthz/etag support
test(regression): add config, cli, and http endpoint coverage
chore(container): run image as non-root and add compose healthchecks
docs(readme): clarify maintenance status, support matrix, and release policy
docs(changelog): add keep-a-changelog scaffold
```

**建议 PR 描述模板**

```md
## 变更摘要
一句话描述这个 PR 解决了什么。

## 为什么现在做
- 当前问题：
- 风险或痛点：
- 不做的代价：

## 具体改动
- 文件：
- 函数 / 命令 / 配置：
- 兼容性影响：

## 测试与验证
- [ ] ruff check .
- [ ] ruff format --check .
- [ ] pytest -m "not smoke"
- [ ] pytest -m smoke
- [ ] python -m build
- [ ] docker build / healthz（如适用）

## 风险与回滚
- 风险等级：
- 回滚步骤：
- 数据兼容性说明：

## Provider 说明
- [ ] 不涉及 provider
- [ ] 涉及 Tushare 频控
- [ ] 涉及 AKShare 兼容性
- [ ] 涉及 BaoStock fallback
```

**建议 changelog 条目**

```md
## [Unreleased]

### Added
- GitHub Actions CI with Python 3.11/3.12 matrix, package build, and artifact upload
- CodeQL workflow and Dependabot updates
- `/healthz` endpoint and ETag support for dashboard API

### Changed
- Tushare default rate limits now align with documented credit tiers
- Runtime and provider dependencies now use explicit version ranges
- CLI validates `YYYYMMDD` inputs and normalizes CSV option lists

### Fixed
- Dashboard no longer recomputes DuckDB summary on every request when the database file is unchanged

### Security
- Container now runs as a non-root user
```

## 参考资料

以下是本次结论中最关键、最有支撑力的主来源。为了避免噪声，我只列真正支撑决策的主证据与官方文档。

- 仓库根目录、README、发布状态、语言占比与目录结构：`miraclecn/alpha-data` 仓库主页。citeturn36view0
- `pyproject.toml` 现状：只声明 `duckdb/pandas/numpy`、可选 provider 和 `pytest`。citeturn40view0
- `config/data_sources.toml` 现状：Tushare 默认 `490/min`。citeturn19view0
- Tushare 官方中文频控与权限文档：积分与频次权限对应表、关于权限。citeturn22search2turn22search6
- AKShare 官方中文文档与安装说明：Python 3.9+，最佳支持 Python 3.12+。citeturn22search15turn22search7
- DuckDB 官方元数据文档：`duckdb_` metadata functions。citeturn33search0
- Dashboard 与 DB summary 当前实现：`dashboard.py`、`db_summary.py`。citeturn25view0turn25view2turn25view4turn26view0
- 当前测试覆盖重点：`test_cli_data_ingest.py`、`test_local_dashboard.py`。citeturn31view4turn37view2
- 当前容器与 Compose 配置：`Dockerfile`、`compose.yaml`。citeturn38view0turn39view0
- GitHub 官方文档：matrix builds、dependency caching、Actions、Dependabot、CodeQL。citeturn23search0turn23search1turn23search9turn24search0turn24search2turn24search3
- PyPA / pytest / Ruff 官方文档：`pyproject.toml`、pytest 集成实践、Ruff 配置。citeturn20search3turn20search5turn20search4turn32search2turn32search6
- pandas / NumPy 官方迁移文档：pandas 3.0 升级建议、NumPy 2.0 迁移指南。citeturn34search0turn34search1turn34search3turn34search18

上述方案里，**最值得马上做的不是大重构，而是先让仓库“有护栏”**：把 CI、CodeQL、Dependabot、依赖范围、Tushare 频控和入口层测试先补上。等这些基础护栏稳定以后，再做大模块拆分，Codex 的成功率、PR 的可审核性和回滚成本都会明显更好。citeturn15view0turn24search0turn24search3turn19view0turn22search2