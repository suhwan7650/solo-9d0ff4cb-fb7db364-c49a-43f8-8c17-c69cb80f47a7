# NodeDrainPolicy CRD 迁移演练（FastAPI + SQLite）

演练 Kubernetes 自定义资源 **NodeDrainPolicy** 从旧版 `v1` 到新版 `v2` 的存储迁移。

- **旧格式 v1**：等待上限 `maxWaitSeconds` 放在 `spec` 顶层
- **新格式 v2**：等待上限收进 `spec.drainConfig`，顶层字段被拒绝
- 迁移期间两个版本的 API 都能读、都能写；**任何写入落库时统一归一化为 v2**
- 后台分批把历史旧策略改写为新格式，迁移过程中新写入的配置不被覆盖
- 迁移进度全部持久化在 SQLite，**进程重启后自动接着处理未迁策略**
- 仍存在旧格式策略时，停用旧版入口的请求会被拒绝并返回清单
- 停用确认后，先前已到达但尚未落库的旧版写入，在事务内再次校验闸口并拒绝（HTTP 410）
- **值班日账**：批次明细只保留最近 20 条，更早的按 UTC 日期归并成日合计；
  归并在后台分批进行（每事务最多 100 条），迁移暂停也照跑，重启后续跑，日账查询不重不漏

## 目录结构

```
app/
  db.py           SQLite 连接、表结构、IMMEDIATE 写事务与进程内写锁
  schemas.py      v1/v2 的 Pydantic 模型（camelCase 别名，额外字段一律拒绝）
  normalizer.py   v1<->v2 归一化与读取投影；存储恒为 v2
  repository.py   事务仓储：CRUD、分批迁移、乐观锁、停用前置检查
  worker.py       后台线程：分批迁移 + 日账归并（状态只存数据库，重启即续）
  main.py         FastAPI 路由（/api/v1、/api/v2、/admin、/docs）
seed.py           播种 6 条旧格式 + 1 条新格式样例策略（幂等，--reset 清空）
scripts/
  e2e_demo.py            真实 HTTP 端到端实测（含杀进程重启、并发写、迟到写入、日账归并/中断续跑）
  add_legacy_policy.py   演练辅助：直接插入一条旧格式行（不走 API）
  seed_ledger_runs.py    演练辅助：插入带指定 UTC 日期的历史批次明细（不走 API）
samples/          两份 CRD 样例（v1 / v2 的 JSON 形态）
tests/            29 项 pytest（含多线程并发、重启续迁、日账归并与查账）
Dockerfile, docker-compose.yml
```

## 数据模型与关键不变量

表 `policies`：

| 列 | 说明 |
| --- | --- |
| `spec_json` | **始终以 v2 形态存储**；仅种子阶段的待迁行暂存原始 v1 形态并带 `is_legacy=1` |
| `is_legacy` | 1 = 等待后台迁移改写；任何 API 写入命中该行都会顺手清零 |
| `resource_version` | 乐观锁版本，每次改写 +1，批次迁移用 `WHERE resource_version=?` 防覆盖 |
| `generation` | 面向客户端的期望版本（`?expectedGeneration=` 冲突返回 409） |
| `migrated_at` | 该行完成 v2 改写的时间 |

另有 `migration_state`（running / batch_size / last_name）、`migration_runs`（每批审计）、
`feature_flags`（`legacy_write_allowed` 闸口）。

### 值班日账（批次明细 → UTC 日合计）

批次审计不断写入 `migration_runs`，为避免明细无限膨胀：

| 表 | 说明 |
| --- | --- |
| `migration_runs` | 每批一条明细；**最近 20 条始终原样保留**，状态接口按批次号倒序列出 |
| `migration_daily_rollups` | 更早明细按 UTC 日（`finished_at` 前 10 位 `YYYY-MM-DD`）归并的日合计：`batches / candidates / migrated / conflicts` |
| `rollup_state` | 单行归并进度（上次归并时间、最后归并日、累计折叠条数），重启据此续跑 |

归并规则与不变量：

1. 保留窗口 = 现存最新 20 条明细的最小 `id`，只归并 `id < cutoff` 的旧明细；
   窗口边界在每个事务内重算，新批次会自动把窗口向前推。
2. 每个归并事务最多处理 **100 条**（`ROLLUP_BATCH_SIZE`，手工接口 `batchSize<=100`）；
   日合计 UPSERT 与对应明细 `DELETE` 在**同一个 `BEGIN IMMEDIATE` 事务**内提交，
   要么合计与清理同时生效，要么都不生效，崩溃不会出现半归并。
3. 日账查询把日合计表与尚未归并的明细在同一快照里相加，
   一条批次任意时刻要么还是明细、要么已进日合计，**不会重复计数也不会丢**。
4. 归并作业与迁移开关相互独立：迁移 `pause` 时归并照常，查询和手工迁批也不受影响。
5. 全部进度只在 SQLite，进程重启后后台线程自动继续未完成的归并。

并发正确性要点：

1. 所有写操作走 `BEGIN IMMEDIATE` 事务 + 进程内 `RLock`，请求线程与迁移线程串行化提交，杜绝 SQLITE_BUSY。
2. 迁移批次按 `resource_version` 条件更新；若该行期间被 API 改写，更新行数为 0，记为 conflict 且**绝不回写旧值**。
3. 旧版闸口检查位于写事务内部（不是请求解析时）：停用与写入谁后提交谁生效，因此"先到达、后落库"的 v1 写入也会被拒绝并回滚。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET/POST | `/api/v1/nodedrainpolicies` | 旧版入口；读时把 cap 投影回顶层，写时归一化为 v2 |
| GET/PUT | `/api/v1/nodedrainpolicies/{name}` | 同上，PUT 支持 `?expectedGeneration=` |
| GET/POST | `/api/v2/nodedrainpolicies` | 新版入口；拒绝顶层 `maxWaitSeconds`（422） |
| GET/PUT | `/api/v2/nodedrainpolicies/{name}` | 同上 |
| POST | `/admin/migration/batch?batchSize=2` | 手动执行一批改写 |
| POST | `/admin/migration/start` / `pause` | 后台工作线程开关 |
| GET | `/admin/migration/status` | 迁移状态与每批审计（最近 20 条）+ 归并进度 |
| GET | `/admin/migration/ledger/daily?day=YYYY-MM-DD` | 日账：省略 `day` 返回全部有账日期（新到旧）；无记录 404、坏日期 400 |
| POST | `/admin/migration/rollup?batchSize=100` | 手动归并一批旧明细（1–100，默认 100） |
| GET | `/admin/migration/rollup/status` | 归并进度（累计折叠条数、待归并条数） |
| GET | `/admin/decommission/status` | 闸口状态 + 旧格式策略清单 |
| POST | `/admin/decommission/legacy` | 停用旧版写入口；有旧格式行则 409 并列清单 |

停用后：v1 写 → `410 LegacyEntryDecommissioned`；v1 读保持可用；v2 读写不受影响。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs （Swagger UI，可直接 Try it out）
```

容器启动命令先幂等执行 `seed.py` 再启动 uvicorn；SQLite 文件位于命名卷
`drain-data`（容器内 `/data/drain.db`），所以 `docker compose restart` /
`docker compose down && up` 后数据与迁移进度都在，自动续迁、自动续跑日账归并。
新增的日账表由 `init_db` 的 `CREATE TABLE IF NOT EXISTS` 幂等建出，**沿用旧数据卷即可升级**，
不需要迁移脚本。归并相关环境变量：`ROLLUP_AUTOSTART`（默认 1）、
`ROLLUP_BATCH_SIZE`（默认且上限 100）。

## 不用 Docker 的本地运行

```bash
python3 -m venv --without-pip .venv        # 本机 Debian 无 ensurepip 时
.venv/bin/python get-pip.py                # 引导 pip（如已具备可跳过）
.venv/bin/python -m pip install -r requirements.txt

.venv/bin/python seed.py --reset
.venv/bin/uvicorn app.main:app --reload --port 8000
# http://localhost:8000/docs
```

### 手工演示流程

```bash
# 1. 看待迁清单（此时停用会 409）
curl -s localhost:8000/admin/decommission/status
curl -s -X POST localhost:8000/admin/decommission/legacy

# 2. 跑一批 / 打开后台自动迁移
curl -s -X POST "localhost:8000/admin/migration/batch?batchSize=2"
curl -s -X POST "localhost:8000/admin/migration/start"

# 3. 迁移期两版都能写（落库都是 v2）
curl -s -X POST localhost:8000/api/v1/nodedrainpolicies \
  -H 'content-type: application/json' --data @samples/legacy-v1-nodedrainpolicy.yaml.json
curl -s -X POST localhost:8000/api/v2/nodedrainpolicies \
  -H 'content-type: application/json' --data @samples/current-v2-nodedrainpolicy.yaml.json

# 4. 清零后停用，迟到的 v1 写入被 410 拒绝
curl -s -X POST localhost:8000/admin/decommission/legacy
```

## 测试与实测

```bash
.venv/bin/python -m pytest tests/ -q          # 29 项单元/并发/重启/日账测试
.venv/bin/python scripts/e2e_demo.py          # 真实 HTTP 端到端实测（86 项断言）
```

实测覆盖：双版本读写、v2 拒绝旧形态、停用前置拒绝（附清单）、迁移批次与
v1/v2 多线程并发改写（新配置不被覆盖）、SIGTERM 杀掉进程后新进程续迁清零、
停用后迟到 v1 POST/PUT 返回 410 且未落库、`/docs` 与 OpenAPI 可访问；
以及日账归并专项——最近 20 条明细保留、按 UTC 日合计、归并中并发查账合计恒定、
每事务不超过 100 条、迁移暂停期手动归并与手工迁批、SIGTERM 中断后新进程续跑归并。

### 手工查看日账

```bash
# 全部有账日期（新到旧），每天给出批次数/候选数/迁成数/冲突数
curl -s localhost:8000/admin/migration/ledger/daily | python -m json.tool
# 指定 UTC 日；rolledUpBatches + detailBatches = batches（各算一次）
curl -s "localhost:8000/admin/migration/ledger/daily?day=2026-12-06"
# 归并进度与待归并明细数
curl -s localhost:8000/admin/migration/rollup/status
# 手动触发一次归并事务（最多 100 条）
curl -s -X POST "localhost:8000/admin/migration/rollup?batchSize=100"
```
