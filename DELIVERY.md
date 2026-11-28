# 交付说明（DELIVERY）

---

# 修复增补：消除改表复算 / 延迟试算对连接接入与结束的阻塞（2026-11-28）

> 任务：`POST /rebalance` 提交前复算会卡住连接接入/结束；并发多笔带
> `plan_delay_ms` 的试算也会拖住这两个操作。修复两种阻塞，使接入/结束能在
> 复算或等待结束前先完成；桶表仍满足目标桶数并按生效时活动连接选例外最少的
> 分配；即使“一进一出、总数不变”也按变化后连接判定；超限保留原表，且响应的
> 最少例外数与连接快照取自同一次判定；Docker Compose 启动并在 `/docs` 试跑；
> 自测两种阻塞与超限。

## A. 问题根因（修复前实测复现）

旧实现用**一把 `RLock` 保护全部状态**，并把“生效时按当前连接枚举求解
（`3^8=6561` 张表）”整段放在持锁临界区内：

- **阻塞一**：`rebalance` 阶段二在锁内复算，期间接入/结束抢不到连接锁，
  必须等整段枚举跑完；
- **阻塞二**：多笔带 `plan_delay_ms` 的试算（`dry_run` 同样要在锁内做生效
  复算）在锁上排队串行复算，等待末尾的接入/结束被这串复算连续挡住。

用“把求解器人为拉长到 0.4–0.5s”的复现脚本（`/tmp/repro/blocking_repro.py`，
仓库外）实测修复前行为：

| 场景 | 修复前接入耗时 |
| --- | --- |
| 复算窗口内接入（阻塞一） | **0.475s**（≈ 一整次求解） |
| 4 笔延迟试算复算排队期间接入（阻塞二） | **0.999s**（≈ 两次求解排队） |

## B. 修复内容（`app/ecmp.py`）

1. **拆分锁**：单把 `RLock` 改为两把相互独立的锁。
   - `_conn_lock`：只保护连接字典 `_connections` 与在用桶表 `_table`，
     接入的“查重+读表+落表”、结束的“查找+删除”都是毫秒级短临界区；
   - `_rebalance_lock`：只串行化改表请求本身，持有期间不阻挡接入/结束。
2. **枚举求解全部移出连接锁**：选表演示求解与生效求解都在锁外执行；
   连接锁内只做 O(8) 的快照拍摄与最终换表，复算和 `plan_delay_ms` 睡眠
   都不再占用连接锁——这是两种阻塞同时消失的关键。
3. **乐观并发（OCC）保证“生效口径”仍然正确**：新增状态版本号
   `_state_version`，接入/结束/换表/复位都会使其 +1。生效阶段先在锁内拍
   “连接集合 + 桶表 + 版本号”的一致快照（`_capture_state_locked`），锁外
   求解后再进锁复核版本：版本未变才提交，期间有任何接入/结束/换表就放弃
   结果、重拍快照锁外重解。由此即使求解移出锁外，启用的桶表仍严格对应
   **提交瞬间** 的连接集合，例外最少性不被破坏。
4. **有界重试 + 持锁兜底**：`MAX_EFFECT_ATTEMPTS=16`，前 15 次走纯锁外
   OCC；极端喧嚣导致版本持续变化时，最后一次退化为持连接锁求解，保证
   改表必定终止且仍对当时连接最优。诊断计数 `effect_retry_count` 记录
   OCC 重试次数（仅观测，不参与判定）。
5. **同一次判定自洽**：响应的 `minimum_exceptions`、`exception_matrix` 与
   `connections` 快照全部取自同一个 `effect_capture`，从数据来源上保证
   “最少例外数与连接快照是同一次判定”；超限时原表不动（`cap_exceeded`）。
6. 文档（本文件 + `README.md` 并发章节、测试结构）同步更新。

> 说明：求解仍是确定性的全枚举（平局取字典序最小），桶数目标、上限闸门、
> 固化出口“原路跑完”、每连接分别计例外等既有语义与响应字段均未改变。

## C. 新增/改动的测试

- 新增 `tests/test_locking.py`（7 项，纯引擎级，用“拉长的求解器”可观测临界区）：
  复算窗口不阻塞接入、不阻塞结束；多笔延迟试算并发不阻塞接入/结束；
  一进一出总数不变按变化后连接翻转上限判定；最少例外数/矩阵/连接快照同次
  判定自洽；OCC 版本复核重试；有界兜底在病态喧嚣下终止且最优。
- 扩展 `tests/test_concurrency.py`（真实 uvicorn 子进程，新增 3 项 HTTP 端到端）：
  6 笔 `plan_delay_ms` 试算并发下接入/结束在窗口一半时间内返回；复算窗口内
  接入/结束即时返回且固化出口不漂移；一进一出总数不变经 HTTP 翻转 cap 判定。

## D. 修复后实测结果（本沙箱真实执行）

环境：Linux + Python 3.11.2，依赖装在仓库外 `/tmp/pylibs`（fastapi 0.165.0 /
pydantic 2.14.4 / uvicorn 0.54.0 / httpx 0.29.0 / pytest 9.2.0）。

1. **两种阻塞已消除**（同一复现脚本，仅替换引擎实现）：

   | 场景 | 修复前 | 修复后（引擎级） |
   | --- | --- | --- |
   | 复算窗口内接入 | 0.475s | **0.000s** |
   | 4 笔延迟试算排队期间接入 | 0.999s | **0.000s** |

   真实 uvicorn HTTP 端到端（`/tmp/repro/http_blocking_check.py`）：

   ```
   [阻塞一] 复算窗口内 接入耗时=3.0ms (201), 结束耗时=2.1ms (200)
   [阻塞二] 6 笔延迟试算并发下 接入耗时=2.6ms (201), 结束耗时=71.1ms (200), 试算全 200
   [超限] status=cap_exceeded min_exc=5 原表保留=True 快照连接=8 矩阵合计=8
   ```

2. **OCC 与兜底**：24 笔带延迟正式改表 + 4 个持续接入/结束喧嚣线程，
   版本复核重试命中 360 次，**每笔响应仍对生效时连接自证最优、桶数达标、
   零出口漂移**；病态喧嚣（每次求解期间状态必变）下打满 15 次乐观重试后由
   持锁兜底成功提交，结果仍最优、请求必定终止。
3. **高压并发**（`/tmp/repro/stress_swap.py`，对真实服务）：60 次并发改表
   （含 `dry_run`、cap=0/1/3/无限、多种目标）全部 200 且独立枚举复核一致，
   存活连接 793 条，漂移 0，错误 0。
4. **既有演练脚本回归**：`scripts/chaos_demo.py` 全断言通过（256 并发接入
   全 201、同号竞争 1×201+31×409、20 次喧嚣改表自证最优、零漂移）；
   `scripts/demo_flow.sh` 走查连续改表/超限保留/放宽启用/dry-run 全部符合预期。
5. **全量测试**：`python -m pytest -q` → **36 passed**（原 26 + 新增 10）。
6. `/docs`、`/redoc`、`/openapi.json` 在真实 uvicorn 上均返回 200。

## E. 余项 / 已知限制

1. **本沙箱无 Docker CLI/守护进程**（`docker` 命令不存在、无 root），无法实跑
   `docker compose up --build`；已用与 Dockerfile 相同的启动方式
   `python -m uvicorn app.main:app` 做等效 HTTP/并发验证，并对 `compose.yaml` /
   `docker-compose.yml` 做 YAML 解析与服务结构校验（两文件内容一致）。
   建议在有 Docker 的环境执行一次 `docker compose up --build` 与
   `docker compose --profile test run --rm tests` 做最终确认。本次改动只涉及
   `app/ecmp.py`、`README.md`、`DELIVERY.md` 与测试文件，Dockerfile/compose/
   依赖均未改动，容器构建路径不受影响。
2. 持锁兜底路径在持续极端喧嚣下会让接入/结束短暂等待一次枚举求解（毫秒级，
   3^8 全枚举）；这是为保证改表必定终止而设的最后手段，正常负载下一次 OCC
   即中，不会走到。
3. 状态仍仅存内存、单 worker（沿用演练定位，未引入持久化/多副本）。

---

# 初次交付记录（原始任务）

> 任务：FastAPI 实现 ECMP 改表演练——8 哈希桶 / 3 上联口，连接按接入时桶表
> 固化出口，改表求“目标桶数达标 + 例外连接最少”的分配，按例外上限决定启用或
> 保留原表；选表期间连接照常接入/结束，生效时重算；Docker Compose 启动并从
> `/docs` 试连续改表与超限；补测并发接入；核对改动并写明功能、实测、未完成项。

---

## 一、所做功能（对照需求逐条）

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI + 8 桶 + 3 口 | `app/ecmp.py` (`BUCKET_COUNT=8`, `PORT_COUNT=3`)、`app/main.py` | 端口编号 `0/1/2`，桶号 `0..7`；初始表 `[0,1,2,0,1,2,0,1]`（桶数 `[3,3,2]`） |
| 填连接号 + 已算好桶号接入 | `POST /connections`（别名 `POST /attach`） | 校验桶号；连接号唯一，同号默认 409，也支持幂等策略；数字连接号自动转字符串 |
| 查出口 / 结束连接 | `GET /connections/{id}/egress`、`GET /egress/{id}`；`DELETE /connections/{id}`、`POST /connections/{id}/end` | 返回固化出口、当前桶表端口、当前是否例外；未知 id 返回 404 |
| 新连接按在用桶表选口 | `SwitchState.attach` | 接入临界区内读表，`egress = table[bucket]` 并固化 |
| 未结束连接沿用接入时出口 | `Connection` 不可变 dataclass | 任何改表都不回写已有连接出口，测试断言零漂移 |
| 出口与在用表不同则每条占一例外 | `exception_matrix()` / `current_exception_count()` | 同一桶上多条连接分别计数；`GET /exceptions` 列明细 |
| 填各口目标桶数 + 例外上限 | `POST /rebalance` | `target_counts=[4,2,2]`、`exception_cap=N`；字段带大量别名，目标也接受端口键对象/查询参数 |
| 桶数达标且例外最少的分配 | `solve_table()` | 全枚举 `3^8=6561` 张表，按 `总连接数 − Σ matrix[b][table[b]]` 求最少例外；平局取字典序最小，确定可复现 |
| 上限内启用 / 超限保留原表 | `SwitchState.rebalance` | `min<=cap` 才替换桶表；否则原表不动，状态 `cap_exceeded` |
| 返回在用桶表 + 最少所需例外数 | 响应顶层 `in_use_table` / `table` 与 `minimum_exceptions` / `min_exceptions` | 同时给候选表 `candidate_table`、各口桶数、实际例外数、中文 `reason` |
| 选表期间连接照常接入/结束 | 两阶段改表 + `RLock` | 快照选表在锁外，不阻塞连接；接入/结束始终可用 |
| 以生效时连接为准，启用表仍须例外最少 | `rebalance()` 阶段二 | 持锁按生效瞬间连接重解，并把“求解+替换”放进同一临界区；用 `exception_matrix` 自证 |
| Docker Compose 启动 | `compose.yaml`（另附等价 `docker-compose.yml`）、`Dockerfile` | `docker compose up --build` 后访问 `:8000/docs`；带 healthcheck；另有 `tests` profile 可在容器内跑测试 |
| 从 /docs 试连续改表和超限 | Pydantic 示例预填 + `scripts/demo_flow.sh` | Swagger 请求体有 example；脚本演示 0 例外连续两次改表、超限保留、放宽上限后启用、结束例外、dry-run |
| 补测并发接入 | `tests/test_concurrency.py` | 真实 uvicorn 子进程 + 多线程栅栏：256 并发异号接入、32 同号竞争、并发结束、喧嚣改表不变量、选表窗口翻转判定 |
| 交付前核对改动 | 见本文第四节 | 全量测试、编译/YAML 校验、逐文件 review、`git status` 核对 |

额外提供：`GET /` 接口索引、`GET /health`、`GET /state` 全量快照、
`POST /reset` 测试/演练复位、`dry_run` 试算、`strict=true` 超限返回 409、
`at_least` 桶数模式、`/api` 与 `/api/v1` 前缀、`scripts/chaos_demo.py`
（纯标准库并发演练）。

---

## 二、实测结果（本沙箱真实执行）

沙箱为 Linux + Python 3.11.2，**没有 Docker CLI/守护进程、没有 root**；
依赖临时安装到 `/tmp/pylibs`（不进入交付目录），用真实 uvicorn 验证。

### 1. 自动化测试：26 项全部通过

命令：`PYTHONPATH=/tmp/pylibs:/workspace python3 -m pytest -q`（最终代码树末次运行）

```
..........................                                               [100%]
26 passed, 1 warning in 10.45s
```

- `tests/test_engine.py` 8 项：求解器与独立暴力枚举交叉验证、每连接例外计数、
  出口固化、重复接入策略、目标校验、超限保留、连续改表、`plan_hook`
  确定性证明“选表后连接变动 → 生效时重算并翻转上限判定”。
- `tests/test_api.py` 12 项：`/docs`、`/openapi.json`、完整业务闭环、
  409/404/422、列表形态与 `/api` 前缀、dry-run、strict 409、`at_least`、
  查询参数/字典目标、响应自证最优、POST 结束别名与 `/api/v1`。
- `tests/test_concurrency.py` 6 项（真实 HTTP 子进程）：

```
test_concurrent_attach_distinct_ids  PASSED   # 256 条异号并发，全 201，出口全对
test_concurrent_attach_same_id_single_winner PASSED  # 恰好 1×201，其余 409
test_concurrent_attach_then_end      PASSED   # 120 个接入→结束→404 生命周期
test_concurrent_end_same_connection_single_winner PASSED
test_rebalance_minimality_under_concurrent_churn PASSED # 8 喧嚣线程 + 25 次改表
test_plan_window_changes_effect_decision PASSED # 1s 选表窗口内加入 8 条，判定 6→12 翻转
```

测试过程中发现并修复了一个**测试自身**的并发栅栏缺陷：`Barrier(32)` 配
240 个任务时，最后不足 32 的 16 个任务会永久等待（服务端恰好留下 224 条连接，
与 `7×32` 吻合；用 faulthandler 抓到所有线程停在 `Barrier.wait` 后定位）。
已把并发数改为 32 整除的 256，全套件约 10 秒结束。

### 2. 并发喧嚣实测（`python3 scripts/chaos_demo.py`，对本地 uvicorn:8000）

```
[并发接入] 256 条 / 32 线程: 201=256, 耗时 0.30s, 吞吐 866 req/s
[同号竞争] 32 个并发请求: 201=1, 409=31
[喧嚣改表] 20 次改表全部 200 且响应自证最优，其中 4 次启用；无 5xx
[终态复核] 活动连接 227 条，独立枚举最少例外=27，服务端=27，一致 ✅
[原路保留] 核对 227 条存活连接的固化出口，漂移 0 条
全部并发演练断言通过 ✅
```

### 3. 连续改表 + 超限走查（`bash scripts/demo_flow.sh`，节选真实响应）

接入 `C1001(b1) C1002(b4) C1003(b0) C1004(b6) C1005(b2)`（默认表出口分别
`1,1,0,0,2`）后：

- 第一次 `target_counts=[4,2,2], cap=0`：
  `status=applied, minimum_exceptions=0`，
  表变为 `[0,1,2,0,1,0,0,2]`；
- 第二次连续改 `[3,2,3], cap=100`：
  `applied, minimum_exceptions=0`，
  表变为 `[0,1,2,0,1,2,0,2]`；
- 第三次 `[4,4,0], cap=0`：
  `status=cap_exceeded, minimum_exceptions=1`，
  候选 `[0,1,0,0,1,1,0,1]`，**在用表保持** `[0,1,2,0,1,2,0,2]`，
  脚本核对“✅ 超限后原表未变”；
- 同目标 `cap=4`：`applied, minimum_exceptions=1`，启用候选表；
  `/exceptions` 显示唯一例外 `C1005 bucket=2 egress=2 table_port=0`；
  `DELETE` 后 `count=0`；
- `dry_run` 只返回候选，在用表不变。

`GET /docs` 与 `/redoc` 实测均为 `200`，`/openapi.json` 列出 18 条主路径
（另有 `/api`、`/api/v1` 等价前缀，已在 schema 中隐藏以免 Swagger 拥挤）。

### 4. 交付物静态校验

- `python -m compileall app tests scripts`：通过；
- `bash -n scripts/demo_flow.sh`：通过；
- `compose.yaml` / `docker-compose.yml`：PyYAML 解析通过，服务与 target 正确；
- 依赖版本（沙箱实测）：fastapi 0.165.0、pydantic 2.14.4、uvicorn 0.54.0、
  httpx 0.29.0、pytest 9.2.0；`requirements.txt` 用区间约束
  （`fastapi>=0.115,<1.0`、`pydantic>=2.7,<3`、`uvicorn[standard]>=0.30,<1`）。

---

## 三、设计与正确性要点

1. **最少例外是全局最优而非贪心**：规模固定为 8 桶 × 3 口，直接全枚举
   6561 张表，简单且可证明最优；测试用第二份独立枚举交叉验证。
2. **生效时口径**：改表请求里的 `minimum_exceptions` 是“拿到锁、按当时连接
   重算”的值；另给 `planned_minimum_exceptions` 便于观察选表窗口的差异。
   求解与换表在同一把锁内完成，不存在“算完到生效之间又被插入变动”的缝隙。
3. **响应自证**：每次改表回带生效时的 `exception_matrix` 与连接快照，
   并发测试据此独立复核；喧嚣结束后再用 `GET /state` 全量复核一次。
4. **并发模型**：普通 `def` 路由由 FastAPI anyio 线程池执行，锁竞争是真实的；
   关键不变量（同号唯一赢家、出口不漂移、无 5xx）均有多线程测试。

---

## 四、交付前核对改动

初始提交是空树（receipt 中的 tree 即空 tree hash），本次全部为新增文件，
已用 `git status` / `find` 逐一对账：

```
Dockerfile compose.yaml docker-compose.yml .dockerignore .gitignore
requirements.txt requirements-dev.txt pytest.ini README.md DELIVERY.md
app/__init__.py app/main.py app/models.py app/ecmp.py
tests/__init__.py tests/conftest.py tests/test_api.py
tests/test_concurrency.py tests/test_engine.py
scripts/demo_flow.sh scripts/chaos_demo.py
```

核对动作：全文编译、YAML 解析、26 项测试全绿、并发脚本与 curl 脚本实跑、
OpenAPI/`/docs` 实测 200；并复查了锁边界、错误码、路由顺序
（`/connections/list` 在 `/connections/{id}` 之前注册）、栅栏整除问题。
未执行任何 git commit（按约定仅在用户明确要求时提交）。

---

## 五、未完成项 / 已知限制（如实说明）

1. **未能在本沙箱真正执行 `docker compose up --build`**：环境内没有
   `docker`/`dockerd`、`/var/run/docker.sock`，也没有 root/sudo 安装守护进程。
   已做的等效验证：
   - 用与 Dockerfile 相同的启动方式 `python -m uvicorn app.main:app
     --host 127.0.0.1 --port 8000` 实跑并通过全部 HTTP/并发验证；
   - `compose.yaml` 通过 YAML 解析且只使用通用标准键，Dockerfile 为常规
     `python:3.12-slim` + pip + uvicorn 结构。
   建议在有 Docker 的机器上最后执行一次 `docker compose up --build` 与
   `docker compose --profile test run --rm tests`。
2. **未跑成 `docker compose config`**：GitHub release 上的 compose 独立二进制
   下载两次均被网络中断/对端空回复；PyPI 的 `docker-compose==1.29.2` 因需源码
   编译旧 PyYAML 失败。故 Compose 文件只做了 YAML 语法层校验，未做 schema 校验。
3. **端口编号选择 `0/1/2`**：需求未规定端口编号。API 同时接受 `"p0"`、
   `"port-1"`、`"uplink-2"` 等写法，但若外部验收脚本假定端口为 `1/2/3`，
   需要在 `app/ecmp.py` 的 `PORT_COUNT`/归一化与响应编号上做一次映射。
4. **目标桶数默认按“精确相等”解释**（三项和须为 8）；若需求方把“达标”解释为
   “每口至少目标值”，请在请求中传 `"mode":"at_least"`（允许目标和 < 8，
   余量按最少例外自由分配）。
5. **状态仅在内存**：演练定位，未要求持久化、鉴权、多副本；多 worker 部署
   （`uvicorn --workers N`）会使各进程状态不共享，因此 Compose 默认单 worker。
6. **算法与 8 桶/3 口的固定规模绑定**（全枚举 6561）。若以后显著扩大桶/口规模，
   应改为按桶独立选择的计数约束 DP/分配算法；当前规模下求解在毫秒级。
7. 本地验证用的 `/tmp/pylibs` 临时依赖目录在交付目录之外，不属于交付物；
   评审环境按 `requirements*.txt` 安装即可。
