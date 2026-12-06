# 收尾报告：共用单源最短路缓存与调价复用判定

任务：多条备份专线共用枢纽，编排、登记校验、复核（含替代栈）重复计算最短路。
本版为每个拓扑引入**共享单源最短路缓存**，支持按拓扑配置保留起点数，实现
批量调价后的缓存复用判据、等距新分流的重判、批量报错原子性与交错一致性，
并通过 API 暴露累计命中/实算计数。

## 1. 实现内容

### 新增文件

- `app/spcache.py` — `SPSourceCache`：每拓扑一个的 LRU 单源最短路缓存。
  - 统一缓存前向 `(dist, count)`（`Graph.shortest_paths_from`）与反向到点
    距离（`Graph.distances_to`，反图 Dijkstra），键为 `("forward"|"reverse", node)`，
    共用 `max_sources` LRU 预算；线程安全（`RLock`）。
  - 累计计数器：`cache_hits`（命中次数）、`compute_count`（实际 Dijkstra 次数）、
    `capacity_evictions`（容量驱逐）、`invalidated_entries`（调价判据驱逐）。
  - `note_price_batch(changes)` 实现题目规定的复用判据（见下）。
  - 容量解析：构造参数 → 环境变量 `SR_SP_CACHE_MAX_SOURCES` → 默认 16。
- `tests/test_cache.py` — 15 个新测试（缓存单元行为、统计 API、四个规定
  场景、线程交错）。
- `scripts/cache_demo.py` — 对运行中服务走四个场景并做 29 项在线断言，
  打印各拓扑缓存计数。
- `scripts/cache_stress.py` — 多线程 HTTP 交错压测，结束后用仓库内
  `app.sr.plan` 以实际边代价构建预言机比对最终计划。
- `.dockerignore` — 排除 `.tools/`、`.git/`、缓存、测试等，缩小构建上下文。

### 修改文件

- `app/sr.py`
  - `plan(..., cache=None)`、`validate_stack(..., cache=None)`、
    `revalidate(..., cache=None)`、`find_earliest_deviation(..., cache=None)`
    全部接受共享缓存；不传时退化为单次调用私有缓存（原有直接调用与既有测试
    行为不变）。
  - 新增 `_forward_sp` 适配：`SPSourceCache` 走共享缓存，普通 dict 仍按
    源节点做调用内缓存（兼容旧辅助函数用法）。
  - `revalidate` 在节点段失效时，偏差扫描复用段首前向结果（原先会再算一次
    A 的 Dijkstra），反向到点距离也入缓存；替代栈 `plan` 同一缓存。
  - **DP 规划/平局规则一字未改**，保证既有 36 个测试与输出契约不变。
- `app/store.py`
  - 每个拓扑记录新增 `lock = threading.RLock()` 与 `sp_cache = SPSourceCache(cap)`。
  - `apply_cost_updates` 改为三阶段并全程持有拓扑锁：
    1. **整批预校验**：所有更新先做正整数代价与“链路存在”检查，重复链路按
       最终值合并、记录批前旧价；任一失败直接抛 `GraphError`，**不改动任何
       链路、不触碰缓存、不升版本**；
    2. 提交全部新代价；
    3. `sp_cache.note_price_batch(changes)` 按判据驱逐不可信条目；
    4. 版本号 +1。
  - 新增 `list_topologies()`。
- `app/models.py` — `TopologyCreate` 增加可选 `cache_max_sources`（1–10000）；
  `TopologyResponse` 增加 `cache_max_sources/cache_hits/compute_count`；
  新增 `CacheEntryModel/CacheStatsResponse/CacheOverviewResponse`。
- `app/main.py`
  - 新增 `GET /topologies/{tid}/cache-stats`（主路径）与
    `GET /topologies/{tid}/cache`（别名，不进 schema）、`GET /cache-stats`
    （全部拓扑汇总）。
  - 建拓扑透传 `cache_max_sources`；规划/登记/复核路由在拓扑锁内执行并注入
    `topo["sp_cache"]`；`GET /topologies/{tid}` 顺带返回缓存计数。
- `docker-compose.yml` — 透传 `SR_SP_CACHE_MAX_SOURCES: ${SR_SP_CACHE_MAX_SOURCES:-16}`。
- `.gitignore` — 忽略 `.tools/`（本机 pip 引导与依赖目录）。
- `README.md` — 新增“共享单源最短路缓存”章节、API 表与两个新脚本说明；
  更正原演示中 C→D=3 场景替代栈的文字（实际平局输出为
  `[A→B, B→D]`；`[A→C, C→D]` 是新增 B→F 等价分流场景的输出）。

## 2. 复用判据（题目规则的实现与正确性说明）

对每个缓存起点 `s` 的旧距离 `d`，对每条从 `s` 可达的改价边 `e=(u,v)`
（批前旧价 `a`、批后新价 `b`），仅当

```text
d[u] + a > d[v]   且   d[u] + b > d[v]
```

对所有改价边都成立时保留该起点条目；否则驱逐，下次请求按当前图现算。
反向条目在反图上把边视为 `v→u`，使用对称不等式
`d_rev[v] + a > d_rev[u]`、`d_rev[v] + b > d_rev[u]`。

充分性：旧价不等式为严格不等号说明任何改价边都不紧于旧最短距离标签，
即没有任何旧最短路经过改价边（正权图中最短路经过边 `(u,v)` 必有
`d[u]+c=d[v]`）；新价严格不等式说明新代价下所有边仍满足
`d[y] ≤ d[x]+c'`，而旧最短路只走未改价边、在新图中长度仍为 `d[x]`，
故 `d` 仍是新最短路距离；沿路径求和还表明任何新最短路若使用改价边必在
该边取等，与严格不等式矛盾。因此**距离与最短路计数（截断 2 的唯一性
判定）都不变**，缓存可安全复用；反之取等（含降价制造等距新分流）即驱逐
重算。批量报错发生在预校验阶段，图与缓存均无变化。

## 3. 实测结果

环境：Python 3.11.2（沙箱无 Docker/Compose、无 root；用 get-pip 引导到
`/workspace/.tools` 后按 `requirements-dev.txt` 安装与镜像完全相同的
fastapi 0.165.2 / uvicorn 0.55.0 / pytest 9.2.0 / httpx 0.29.0）。

### 3.1 自动化测试

- 改动前基线：`36 passed`。
- 改动后全量：**`51 passed`**（原 `tests/test_sr.py` + `tests/test_api.py`
  36 个全部保持通过；新增 `tests/test_cache.py` 15 个全部通过）。
- 覆盖题目要求的四类自测：
  - 无关调价：`test_irrelevant_reprice_reuses_cache_and_matches_live`
    （E→D 2→5 后 A 条目保留、`compute_count` 不变、计划与现算预言机一致、
    登记栈仍 valid）；
  - 新增等价分流：`test_new_equivalent_diversion_forces_recompute_and_rejudgement`
    （F→D 5→1 使 A→D 距离仍为 3、计数变 2；条目被驱逐；limit=1 无解
    需 2 标签；limit=3 输出 `[A→C, C→D]`；复核定位 1 跳 B→F）；
  - 批量调价报错：`test_failed_batch_update_is_atomic_and_queries_stay_consistent`
    （`[C→D=99, X→Y=1]` 返回 400；版本仍 1、C→D 仍 1、缓存计数不变；
    后续计划/复核与实际代价一致；之后正常调价仍生效）；
  - 查询交错：`test_interleaved_updates_and_queries_remain_consistent`
    （6 线程规划 + 2 线程复核 + 1 线程 24 次交替调价，全部响应结构正确、
    复核恒 valid，终态计划与独立 Graph 预言机一致）。
- 另有 LRU 容量/驱逐计数、env 默认 cap 与 per-topology 覆盖、cap=0 → 422、
  全局汇总、别名路由等测试。

### 3.2 活服务演示（与 Docker CMD 相同的 uvicorn 入口）

- `uvicorn app.main:app --host 127.0.0.1 --port 8000` 启动后，原
  `scripts/demo.py` 全生命周期正常（建拓扑→1 标签 A→D→登记→C→D=3→
  at_risk，0 跳 A 分流 E，审计历史追加）。
- `python3 scripts/cache_demo.py http://127.0.0.1:8000`：
  **29 项检查全部 PASS，0 失败**。关键计数：
  - 共享场景拓扑（cap=8，经历首次规划、登记、两次复核、E→D 无关调价、
    调价后重规划、报错批次与恢复查询）：
    `cache_hits=16, compute_count=1, invalidated_entries=0` —— 对源 A 的
    Dijkstra 全程只实际执行 **1 次**（DP 内对 A 的多次探测与各请求复用均
    计为命中；一次计划对 A 有 3 次查表：1 次 miss + 2 次命中）。
  - 新 ECMP 拓扑（F→D 5→1 批量）：调价后 `invalidated_entries=1`、
    A 条目消失；重算并完成偏差扫描/替代规划后
    `compute_count=5`（前向 A/B/C + 反向 D 等），条目
    `[reverse D, forward A, forward B, forward C]`；偏差
    `hop_index=1, B→F`，替代栈 2 标签 `[A→C, C→D]`。
  - 报错场景：混合批次 400 且 `C→D` 未被改成 99、版本不变、缓存计数不变。
  - `GET /cache-stats` 汇总三个拓扑 `total_cache_hits=40,
    total_compute_count=11`。
- Docker 风格入口复验：`--host 0.0.0.0 --port 8011` 且
  `SR_SP_CACHE_MAX_SOURCES=3` 启动；不带 `cache_max_sources` 建的拓扑
  stats 返回 `max_sources=3`（环境变量生效），显式传 8 的拓扑仍为 8
  （per-topology 覆盖优先）；该实例上 cache_demo 再次 **29/29 PASS**。
- 交错压测 `scripts/cache_stress.py`（真实 HTTP + 多线程）：
  - 8 规划线程 ×25 轮（200 次计划）+ 4 复核线程 ×12（48 次复核）+
    50 次交替调价：压测拓扑 `cache_hits=654, compute_count=1`，
    `oracle matches final API plan: True`，`STRESS PASSED`。
  - 加重到 12 线程 ×40（480 计划）+ 6×20（120 复核）+ 80 次调价
    （版本到 81）：`cache_hits=1566, compute_count=1`，耗时 3.88s，
    预言机一致，`STRESS PASSED`。
- `GET /docs` 与 `/openapi.json` 均 200；schema 含
  `/cache-stats`、`/topologies/{topology_id}/cache-stats` 及
  `TopologyCreate.cache_max_sources`、`CacheStatsResponse` 全部字段；
  别名 `/topologies/{id}/cache` 实测 200，未知拓扑 stats 404。
- 两个服务运行期间 uvicorn 日志中 `500/Traceback/ERROR` 计数为 0；
  `python3 -m compileall app scripts tests` 通过；
  `docker-compose.yml` 经 PyYAML 解析合法。

复现命令：

```bash
pip install -r requirements-dev.txt
python3 -m pytest -q                      # 51 passed
uvicorn app.main:app --host 0.0.0.0 --port 8000   # 或 docker compose up --build
python3 scripts/demo.py
python3 scripts/cache_demo.py http://localhost:8000
python3 scripts/cache_stress.py http://localhost:8000 --threads 8 --rounds 25
# 浏览器打开 http://localhost:8000/docs 查看 cache 分组与新字段
```

## 4. 余项与说明

1. **Docker Compose 未在本沙箱实际执行**：环境中没有 `docker`/`docker-compose`
   二进制、无容器守护进程与 `/var/run/docker.sock`，且当前 uid 非 root、
   无 sudo。已用镜像内同一 Python 依赖版本与同一 uvicorn 启动命令完成等价
   活体验证；`Dockerfile` 仍只 `COPY app ./app`（新模块 `app/spcache.py`
   自动包含），compose 仅新增一个环境变量透传并通过 YAML 校验。请在有
   Docker 的环境执行 `docker compose up --build` 后跑
   `scripts/cache_demo.py` 复核。
2. 缓存为**进程内**状态，与既有离线工具定位一致；compose 当前是单 uvicorn
   worker，缓存与计数全局有效。若未来 `--workers N` 多进程，各 worker 各有
   缓存（复用判据仍保证正确性，只是命中率与 `/cache-stats` 计数按处理请求
   的 worker 分别累计）；需要全局计数/共享可把 `SPSourceCache` 替换为
   Redis 实现，接口无需改动。
3. 命中计数包含同一请求内 DP 对同一源的重复查表（均为真实缓存命中）；
   `compute_count` 严格等于实际执行 Dijkstra 的次数，可用于核对“少算最短路”
   的效果（实测复用场景下数十至千余次查表仅 1 次实算）。
4. 工作区 git 索引在会话开始时就是归档留下的“基线文件已暂存删除、工作树
   为未跟踪新文件”状态（见初始 `git status` 快照）；本次未执行任何
   commit（用户未要求），全部改动都在工作树中。`.tools/` 是本机引导的
   pip 与依赖（约 102 MB），已加入 `.gitignore` 与 `.dockerignore`，不属于
   交付应用。
5. 未改动规划算法与既有 API 行为；README 中一处与实际平局输出不符的旧演示
   文字已更正。
