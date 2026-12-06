# 离线段路由编排（Offline Segment Routing Orchestrator）

跨机房备份流量必须沿网管指定的逐跳线路转发，而入口设备能压入的标签数量有限。
本服务用 FastAPI 实现离线的段路由（SR-MPLS 风格）编排：录入有向拓扑与正整数链路
代价后，为指定线路计算**标签数最少**的段栈；网管可登记采用的段栈，调价后按新代价
复核，若原栈可能走偏则指出最早可能偏离的一跳并给出替代栈。

## 概念与规则

- **指定线路**：一个有序节点列表 `path = [v0, v1, …, vn]`，每一跳 `(vi, vi+1)`
  必须是拓扑中存在的有向链路。
- **邻接段（adjacency segment）**：精确钉住一跳指定链路，占 1 个标签，永不走偏。
- **节点段（node segment）**：把流量沿最短路送往某中间/目标节点，占 1 个标签。
  仅当从当前位置到该节点的**每条最短路都与指定路段一致**（即指定路段是唯一最短
  路，无 ECMP 分支）时才可用。
- **编排目标**：段栈能走完整条线路且标签数不超过上限；服务返回标签数最少的段栈
  （平局时优先节点段、优先更长的跳跃）。最少标签数仍超限则报告无解，并给出所需
  的最少标签数。
- **复核**：调价（只允许修改已有链路的代价，拓扑版本号 +1）后对已登记栈重放校验。
  邻接段永远安全；节点段重新做唯一最短路检查。若失效，报告**最早可能偏离的一跳**
  （位置、期望下一跳、可能分流到的替代下一跳），并按新代价重新规划替代栈；替代栈
  也不可行时明确报告无解。原登记永不修改，复核结果追加进审计历史。

## 运行

```bash
docker compose up --build
# 打开 http://localhost:8000/docs 进行交互式演示
```

本地开发（Python 3.11+）：

```bash
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/topologies` | 录入有向拓扑（名称 + 链路列表，可选 `cache_max_sources`） |
| GET | `/topologies/{tid}` | 查看拓扑与当前版本（含缓存容量与累计计数） |
| POST | `/topologies/{tid}/plans` | 为指定线路规划最少标签段栈 |
| POST | `/topologies/{tid}/registrations` | 登记采用的段栈（先按当前代价校验） |
| GET | `/topologies/{tid}/registrations` | 列出全部登记 |
| GET | `/topologies/{tid}/registrations/{rid}` | 查看原登记与复核历史 |
| POST | `/topologies/{tid}/cost-updates` | 调价（已有链路的新代价，整批原子），版本 +1 |
| POST | `/topologies/{tid}/registrations/{rid}/revalidate` | 按新代价复核登记栈 |
| GET | `/topologies/{tid}/cache-stats` | 该拓扑共享 SSSP 缓存的条目、容量与累计命中/实算次数（别名 `/topologies/{tid}/cache`） |
| GET | `/cache-stats` | 全部拓扑的缓存计数汇总 |
| GET | `/health` | 健康检查 |

## 演示流程（也可在 /docs 中逐步执行）

```bash
# 1. 录入拓扑：指定线路 A-B-C-D（各代价 1），备选绕行 A-E-D（各代价 2）
curl -s -X POST localhost:8000/topologies -H 'Content-Type: application/json' -d '{
  "name": "demo",
  "edges": [
    {"source":"A","target":"B","cost":1},
    {"source":"B","target":"C","cost":1},
    {"source":"C","target":"D","cost":1},
    {"source":"A","target":"E","cost":2},
    {"source":"E","target":"D","cost":2}
  ]}'
# 2. 规划：线路 ["A","B","C","D"]，标签上限 3 → 1 个节点段 A->D
curl -s -X POST localhost:8000/topologies/<tid>/plans -H 'Content-Type: application/json' \
  -d '{"path":["A","B","C","D"],"label_limit":3}'
# 3. 登记返回的段栈
curl -s -X POST localhost:8000/topologies/<tid>/registrations -H 'Content-Type: application/json' \
  -d '{"path":["A","B","C","D"],"label_limit":3,"segments":[{"type":"node","source":"A","target":"D","hops":["A","B","C","D"]}]}'
# 4. 调价：C->D 从 1 调到 3（绕行 A-E-D 变得更便宜）
curl -s -X POST localhost:8000/topologies/<tid>/cost-updates -H 'Content-Type: application/json' \
  -d '{"updates":[{"source":"C","target":"D","cost":3}]}'
# 5. 复核：status=at_risk，最早可能偏离第 0 跳（A 处可能分流到 E），
#    并给出 2 个标签的替代栈（当前平局规则下为 [节点段 A->B, 节点段 B->D]；
#    若新增的是 B->F 等价分流，则替代栈为 [节点段 A->C, 节点段 C->D]）
curl -s -X POST localhost:8000/topologies/<tid>/registrations/<rid>/revalidate
```

一键演示（服务已启动时）：`python3 scripts/demo.py`

缓存专项演示（四个规定场景 + 29 项在线断言，结束时打印各拓扑
`cache_hits` / `compute_count`）：

```bash
python3 scripts/cache_demo.py http://localhost:8000
```

调价/查询交错压测（多线程并发规划与复核，同时交替调价，结束后用进程内
现算结果作为预言机比对最终计划）：

```bash
pip install -r requirements-dev.txt   # 需要 httpx
python3 scripts/cache_stress.py http://localhost:8000 --threads 8 --rounds 25
```

## 测试

```bash
pip install -r requirements-dev.txt
python3 -m pytest -q
```

- `tests/test_sr.py`：最短路计数、节点段唯一性判定、DP 规划、标签上限无解、
  最早偏离跳定位（段首/段中/不可达）、邻接段永不走偏、登记校验。
- `tests/test_api.py`：建拓扑 → 规划 → 登记 → 调价 → 复核全生命周期，
  原登记保留与审计历史、无解分支、各类 400/404。
- `tests/test_cache.py`：共享缓存计数与 LRU 容量、复用谓词（无关调价保留、
  旧价紧边驱逐、新等价最短路等距但计数变化驱逐、反向条目对称判定）、
  统计 API 与跨请求共用、四个规定场景（无关调价 / 新增等价分流 /
  批量调价报错原子性 / 线程交错一致性）。

## 共享单源最短路缓存

几条备份专线共用枢纽时，编排、登记校验与复核（含复核失败后的替代栈规划）
原先各自新建临时 Dijkstra 缓存，同一枢纽起点的最短路会被反复计算。现在每个
拓扑记录持有一个 `app/spcache.py:SPSourceCache`，上述四条路径全部经它获取
前向 `(dist, count)` 与反向到点距离：

- **容量可配置**：每个拓扑最多保留 `cache_max_sources` 个 Dijkstra 起点结果
  （前向起点与反向目标共用一个 LRU 预算，超出按最久未用驱逐并计
  `capacity_evictions`）。建拓扑时可在 `POST /topologies` 传
  `"cache_max_sources": 8`（1–10000）；省略时取环境变量
  `SR_SP_CACHE_MAX_SOURCES`（docker-compose 已透传，默认 16）。
- **累计计数**：`GET /topologies/{tid}/cache-stats` 返回
  `cache_hits`（命中次数）、`compute_count`（实际执行 Dijkstra 次数）、
  `entry_count`、`max_sources`、`capacity_evictions`、
  `invalidated_entries` 与当前条目；`GET /cache-stats` 汇总全部拓扑。
  计数跨调价版本累计，仅在进程重启或 `store.reset()`（测试夹具）时清零。
- **批量调价后的复用判据**：一批调价提交后，对每个缓存起点 `s` 的旧距离
  `d`，逐条检查“从 `s` 可达的改价边” `e=(u,v)`（旧价 `a`、新价 `b`）：

  ```text
  d[u] + a > d[v]  且  d[u] + b > d[v]
  ```

  全部满足才继续复用该起点结果；任一条不满足（旧价下该边就在最短路上，
  或新价使其变紧/形成等代价分流）就驱逐该条目，下次请求按实际链路代价
  现算。该判据是充分的：满足时所有旧最短路都不经过改价边，且新代价下也
  没有最短路能使用改价边，因此距离与最短路计数（截断到 2 的唯一性判定）
  都与缓存一致。反向（到目标）条目在反图上按对称判据处理。
- **等距新分流**：例如 `F->D` 由 5 调到 1 后 `A-B-F-D` 与
  `A-B-C-D` 同为代价 3（`A->D` 距离不变但计数变为 2），新价判据取等号
  触发驱逐与重算，节点段 `A->D` 随即按新计数判为不可用，复核定位到
  第 1 跳 `B` 可能分流到 `F`。
- **报错与交错一致性**：`POST /cost-updates` 先整批校验（代价为正整数、
  所有链路均存在）再提交，任何一条失败都不改动任何链路、不触碰缓存，
  返回 400；每个拓扑一把 `RLock`，把“校验→改价→缓存判定→版本号 +1”与
  规划/登记/复核的“取缓存/算最短路”整体串行化，因此调价报错或与计算
  交错后，后续请求与按实际链路代价现算的结果一致（见
  `tests/test_cache.py::test_interleaved_updates_and_queries_remain_consistent`
  与 `scripts/cache_stress.py`）。

## 设计说明与已知限制

- 并行边按最小代价合并（最短路意义下不可区分）；不允许自环与零/负代价。
- 节点段可用性 = 指定路段是**唯一**最短路（Dijkstra + 最短路计数，计数截断到 2）。
- 最早偏离跳：沿指定路段顺序扫描，找到第一个满足“指定前缀仍是最短路、且存在一条
  非指定出边落在某条最短路上”的位置。
- 状态保存在进程内存中（离线工具），重启即清空；如需持久化可替换 `app/store.py`。
- 调价只支持修改已有链路代价，不支持增删链路/节点（可作为后续扩展）。
- 缓存只覆盖单源最短路结果（前向 + 反向到点）；缓存容量按“Dijkstra 起点数”
  LRU 限制，超出容量的条目被驱逐后下次请求自然重算，不影响正确性。
- 本次改动的实现说明、实测数据与余项见 `REPORT.md`。
