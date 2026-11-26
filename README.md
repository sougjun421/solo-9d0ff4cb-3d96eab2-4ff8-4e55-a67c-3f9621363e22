# 定时备份锁文件检修台（Flask + 真实 flock）

## 背景与要复现/处理的两类问题

多个定时备份任务共用同一份锁文件（如 `/var/lock/backup.lock`）。

**问题一：锁文件被替换（rename）后双锁并存。** 运维把锁文件**替换**成一份新文件后：

- 已经持锁的旧任务仍持有**旧 inode** 上的 flock（路径已不指向它，但 fd 上的锁仍有效）；
- 新任务按同一路径打开并锁住的是**新 inode** 的文件；
- 于是两份“同名锁”同时被持有，互斥保护失效。

**问题二（本次新增）：备份主进程退出后，卡住的压缩子进程仍占着同一把 flock。**

- 备份主进程可能 fork 出压缩子进程，并把锁 fd 交给它 / 由它对同一锁文件加锁；
- 主进程异常退出后，卡死的压缩子进程（甚至忽略 SIGTERM）仍然存活，flock 不释放；
- 后续备份全部阻塞在同一把锁上。值班员需要从检修台**按任务**找到并结束这个
  遗留的持锁子进程，且不能误杀仍在运行的主任务或已经接手的新持有者。

本项目提供一个 Linux 检修页，用**真实的 `fcntl.flock(LOCK_EX)`** 复现上述场景，
并给出标准修复流程：停派 → 让已持锁任务自行结束 / 按任务清理残留子进程 →
按最新文件重新核验 → 恢复派发。

## 快速开始（沿用现有 Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

数据（任务状态、锁文件、换锁历史、事件日志、子进程取锁回执）持久化在命名卷
`backup_data`（容器内 `/data`）。

环境变量（`docker-compose.yml` 已给默认值）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `BM_DEFAULT_DURATION` | 10 | 样例备份默认持锁秒数，网页每次发起可覆盖 |
| `BM_SCHEDULE_INTERVAL` | 0 | 定时备份间隔秒数，0=关闭定时、仅手动发起 |
| `BM_MAX_INFLIGHT` | 6 | 同时在途（排队/持锁）任务上限 |
| `BM_TICK_INTERVAL` | 0.3 | 后台调度循环周期秒数 |
| `BM_LOCK_RETRY_INTERVAL` | 0.25 | worker 取锁轮询间隔秒数 |
| `BM_CLEANUP_TERM_GRACE` | 3 | 残留清理：SIGTERM 后宽限秒数，仍在则升级 SIGKILL |
| `BM_CLEANUP_KILL_TIMEOUT` | 5 | SIGKILL 后等待确认退出的最长秒数 |
| `BM_ORPHAN_HOLD` | 120 | “残留锁样例”压缩子进程最长持锁/存活秒数（安全上限） |
| `PORT` | 8080 | HTTP 端口 |

## 页面能做什么

- 设定样例备份的**运行（持锁）时长**并发起备份；
- **发起残留锁样例（本次新增）**：一键构造“主进程退出、压缩子进程对同一锁文件
  持真实 flock 且忽略 SIGTERM”的残留现场，可设定子进程最长保持秒数；
- 每个任务行都有 **“清理残留锁”** 操作与清理状态列（本次新增）：
  - 主进程还在运行 → **拒绝清理**并提示原因；
  - 点击后先显示 **“清理中 cleaning…”**；
  - 先发 SIGTERM，宽限后仍存活（样例会忽略）则自动升级 **SIGKILL**；
  - **确认原持锁子进程已退出**后才显示 **“✅ 已完成 completed”**；
  - 终止失败显示红色原因，按钮变为 **“重试清理”**，原任务记录保留；
  - 完成后保留 **“再次清理原任务”** 按钮，用于验证接手后的幂等；
- **替换锁文件**：在锁目录生成新一代文件（带随机 generation 标记），
  经 `fsync` + `os.replace` 原子换名，任何时刻都可换，检修中也可以；
- **开始检修（停派）** 与 **修复·核验并恢复派发**；
- 查看每个任务的状态（含 `orphaned` 残留态）、主 PID / 持锁子 PID、等待原因、
  **持有的锁 inode/代次**；
- 查看内核视角的 **`/proc/locks`**（FLOCK 记录，并标注归属任务、代次、是否当前文件）；
- 查看换锁历史与事件日志；页面平时每 2 秒自动刷新，清理进行中自动加快到 0.7 秒。

## 残留锁按任务清理：实现说明

### 样例进程模型

- `app/worker.py --orphan-sample` 是任务的“主进程”：它启动
  `app/compressor.py` 压缩子进程，然后等待子进程的取锁就绪回执
  （`/data/ready/<job_id>.json`）；
- 压缩子进程自己 `open(config.LOCK_PATH)` 并 `flock(LOCK_EX|LOCK_NB)`
  轮询取锁，成功后 `fstat` 记录 inode、写回执，并默认忽略 SIGTERM 持续持锁；
- 主进程拿到回执后，把 `holder_pid`（子 PID）、`holder_starttoken`
  （`PID:starttime`，来自 `/proc/<pid>/stat` 第 22 列）、`locked_ino`
  等原子写入任务 JSON，状态置为新状态 **`orphaned`**，随后立即 `os._exit(0)`；
- 子进程被 reparent 给 PID 1 / 亚父，继续持锁，后续备份在同一把 flock 上等待。

> 为什么让子进程自己加锁，而不是纯 fd 继承后由主进程加锁？两种方式锁都真实有效，
> 但纯 fd 继承时 `/proc/locks` 的 pid 属主是“调用 flock 的主进程”；主进程被
> waitpid 回收后，在部分内核/沙箱视角下该 FLOCK 会显示 pid=0 甚至不在
> `/proc/locks` 列出（锁仍真实持有，第三方试探取锁会被挡住，`/proc/<pid>/fdinfo`
> 也仍有 lock 记录）。由存活的子进程自己加锁，`/proc/locks` 的 pid 列就是
> `holder_pid`，所有环境下都能直接把内核记录与待清理进程对应起来。

### 清理状态机（落盘在任务 JSON 的 `cleanup` 字段）

```
idle ──POST /api/jobs/<id>/cleanup──► cleaning ──确认 holder 退出──► completed
                                          │
                                          └──信号被拒/KILL 后仍存活──► failed（可重试）
```

`cleanup` 记录包含：`state`、`target_pid`、`target_starttoken`、`phase`、
`signals`（实际发过的信号序列，如 `["SIGTERM","SIGKILL"]`）、`message`、
`reason`、时间戳。清理由 Console 的后台 daemon 线程执行，HTTP 立即返回
`cleaning`，前端靠快速轮询看到终态。

关键安全/正确性规则（`Console.cleanup_job` / `_run_cleanup`）：

1. **主进程守卫优先**：任务 `pid` 仍真实运行（非僵尸 `Z/X`）时直接返回
   `ok:false, code:"MAIN_ALIVE"`，不启动清理。僵尸态视为主体已退出
   （flock 已随 fd 关闭释放）。
2. **只认任务登记的 `holder_pid`**：绝不按“当前谁拿着这个 inode”去杀进程，
   因此不会波及无关任务。
3. **PID 复用防护**：发信号前比对 `holder_starttoken`（PID + 进程启动时刻），
   不一致返回 `code:"PID_REUSED"` 并拒绝终止。
4. **TERM → KILL 升级**：先 `SIGTERM` 并轮询 `BM_CLEANUP_TERM_GRACE` 秒；
   仍存活则 `SIGKILL`，再在 `BM_CLEANUP_KILL_TIMEOUT` 内确认退出。
5. **完成判据只有“原 holder_pid 主体已退出”**（`/proc/<pid>/stat` 不存在或为
   `Z/X`），并尽力 `waitpid(pid, WNOHANG)` 收尸（容器内本服务是 PID 1，
   孤儿压缩子进程 reparent 到本进程，需要显式回收）。**不**把“该 inode 上没有
   flock”作为完成条件——因为锁可能恰好在 holder 死后被另一笔备份接手。
6. **幂等**：`cleanup.state == "completed"` 后再次调用，立即返回
   `cleanup_state:"completed", idempotent:true`，不做任何信号操作。
   所以“另一笔备份接手同一把锁后，重复清理原任务”仍返回已完成，新持有者的
   PID 与锁都不受影响。即使 completed 记录丢失，只要登记的 holder_pid 已不存在，
   也会重新确认并补写 completed。
7. **失败可重试**：`PermissionError`（权限不足）、SIGKILL 后仍未退出（如 D 状态）
   等都会落 `failed` + 可读 `reason`；再次 POST 会重新执行清理。
8. **重启恢复**：服务启动时把上次未走完的 `cleaning` 复位为
   `failed`（“服务重启导致清理过程中断，请重试”），避免永久卡在清理中。

### 新增/相关 HTTP 接口

| 方法与路径 | 说明 |
| --- | --- |
| `POST /api/sample/orphan-lock` | 发起残留锁样例，body 可选 `{"hold":120}` |
| `POST /api/jobs/<job_id>/cleanup` | 按任务清理残留持锁子进程（主入口） |
| `POST /api/cleanup` | 等价入口，body `{"job_id":"..."}`，便于脚本对接 |
| `POST /api/backup` | 原有发起备份；现也接受 `"kind":"orphan"` 与 `hold` |
| `GET /api/snapshot` | 快照；job 中含 `kind/holder_pid/holder_starttoken/cleanup` |

业务级拒绝沿用本项目约定返回 HTTP 200 + `{"ok":false,"code":...,"reason":...}`；
任务不存在返回 404 JSON。

### 两道停派闸门（原有设计，保留）

1. **调度器闸门**：检修标志落盘 `/data/maintenance.json`，激活后调度线程不再
   spawn 新 worker，新任务只留队列（`queued`、无 PID）。
2. **worker 闸门**：在途 worker 每轮取锁前先读检修标志，激活时不开文件、不取锁，
   置 `waiting / wait_reason=maintenance`；取锁 `LOCK_NB` 轮询，取锁瞬间双重核验
   （检修标志 + inode）。

### 不缓存旧 fd（原有设计，保留）

worker 每轮重新 `open()` 当前锁路径，没抢到立刻关闭 fd 再重试；锁文件被替换后
下一轮自然打开新文件。持锁后 `fstat` 记录真实 inode。

### 修复核验流程（原有，保留）

“修复”不杀普通任务，只停派，让持锁任务自行结束；恢复前依次：锁路径与最新一代
历史一致 → 无存活 `running` 持锁任务 → `/proc/locks` 无相关 FLOCK → 对最新文件
NB 试探取锁并复核 inode。任一步失败保持停派并在横幅给出原因。
（残留子进程改由新增的“按任务清理”处理，不与该核验耦合。）

### 目录结构

```
app/
  config.py       # 路径与可调参数（环境变量，默认 /data），新增 READY_DIR/清理参数
  common.py       # 原子 JSON、维护标志、/proc/locks 解析、/proc/<pid> 状态/启动标识/waitpid
  worker.py       # 备份子进程 + --orphan-sample 主进程协调逻辑
  compressor.py   # 【新增】“压缩子进程”：真实 flock 持有者，默认忽略 SIGTERM
  app.py          # Flask、调度线程、换锁、核验、Console.cleanup_job 状态机、快照 API
  templates/index.html  # 单页检修台（原生 JS，自适应轮询 + 清理列/样例入口）
scripts/
  smoke_test.py            # 端到端冒烟：场景 A/B/C + 新增场景 D
  test_cleanup_unit.py     # 【新增】清理失败/重试/守卫/幂等/PID 复用 进程内自测
Dockerfile / docker-compose.yml / requirements.txt
```

## 自测结果（本次交付前实跑）

执行环境：Linux 6.8 沙箱，uid=1001，**无 docker / 无 root / 系统 Python 3.11 且
最初没有 pip 与 Flask**。把 `Flask==3.1.0 / waitress==3.0.2 / requests` 装到独立
目录 `/tmp/pydeps` 后，用 `PYTHONPATH=/tmp/pydeps` 运行与镜像同源的代码；
compose YAML 用 PyYAML 单独做了解析校验。

1. **`scripts/smoke_test.py` 全量通过（exit=0，场景 A/B/C/D 全 PASS）**。
   其中新增 **场景 D** 实测：
   - 普通 running 主任务点清理 → `code=MAIN_ALIVE` 拒绝，原因含“主进程…仍在运行”；
   - 发起残留样例 → `orphaned`，`holder_pid` 存活，第三方 NB 试探取锁被 BLOCKED；
   - `/proc/locks` 中恰好有 `pid=<holder_pid>, inode=<locked_ino>` 的 FLOCK，
     快照正确归属到该任务与代次；
   - POST cleanup 立即返回 `cleaning`，0.4s 后任务文件确为 `cleaning`；
   - 约 2s 宽限后 signals=`['SIGTERM','SIGKILL']`，状态 `completed`，
     holder 主体已退出，NB 试探变为可加锁（锁已腾出）；
   - 发起新备份接手同一 inode 并 running；再次 POST 原任务 cleanup →
     `completed + idempotent:true`；1.5s 后新任务仍是同一 PID 的 running，
     NB 试探仍 BLOCKED，原 cleanup 的 `target_pid` 仍是最初 holder。
   - 原有 A（双锁）、B（检修闸门/换锁核验）、C（首页 200）均保持通过。
   - 说明：跑 B 时曾在机器高负载下出现过一次 `j2 -> running 30s` 超时
     （flock 等待者不保证 FIFO，j3/j4 可能先拿到 20s 锁），清理后台负载后重跑即
     全绿；这是该既有场景的时序余量问题，与本次清理改动无关。

2. **`scripts/test_cleanup_unit.py` 全部 PASS（7 组断言）**，覆盖冒烟不便构造的
   “终止被拒”分支：主进程存活 MAIN_ALIVE；注入 `PermissionError` 时
   `failed` 且 reason 含“权限”、真实目标未被误杀；恢复后重试经真实 SIGTERM
   完成；重复调用 idempotent；启动标识不符返回 PID_REUSED 且不发信号；
   目标已死直接 completed；未派发任务 NOT_DISPATCHED。

3. **网页级实测（jsdom 加载真实 `templates/index.html`，点击真实按钮，
   fetch 桥接到本机真实起的服务）全部 PASS**：点击“发起残留锁样例”→
   行内出现“残留持锁 orphaned”和“子:<pid>”；点击“清理残留锁”→
   页面先出现“🧹 清理中 cleaning…”→ 随后“✅ 已完成 completed”且信息含 SIGKILL、
   出现“再次清理原任务”；新备份接手后对其 running 行点清理 → 弹出含“主进程…
   仍在运行”的拒绝 toast；点原任务“再次清理”→ 弹出“幂等”提示；后端核对新持有者
   PID/状态不变、清理目标未被改成新 PID；全程无 JS 运行错误。内联脚本另通过
   `node --check` 语法检查。

4. **重启恢复实测**：构造 `cleanup.state=cleaning` 的任务后新建 `Console()`
   （等价服务重启），记录被复位为 `failed` 且原因提示重启中断；再次清理对已不存在
   的目标返回 `completed`。

5. **顺带修复一个基线解析 bug**：本机 `/proc/locks` 的设备主次设备号形如
   `00:3d`，主次号是**十六进制**，而基线 `parse_proc_locks` 用十进制
   `int("3d")` 解析会 ValueError 并跳过所有 FLOCK 行（表现为基线冒烟场景 A
   在本环境首次运行超时、快照 `proc_locks=[]`）。已改为
   `int(major/minor, 16)`、inode 按十进制解析，修复后 A 稳定通过。

## 已知限制 / 未完成项（余项）

1. **未实际执行 `docker compose up --build`**：当前沙箱无 docker 守护进程也无
   root 安装权限；仅完成了 compose YAML 解析、Dockerfile/启动命令与卷/端口的
   静态核对。首次在有 Docker 的环境交付时请跑一次
   `docker compose up --build`，并按上面的网页步骤点一遍残留清理与接手后重复清理。
2. **未使用真实 Chromium/人工浏览器点击**：环境无浏览器且无法 root 安装系统库；
   网页验证用 jsdom 执行真实内联 JS + 对接真实后端完成。建议交付前在真实浏览器里
   再肉眼确认一次 0.7s 快速轮询下“清理中→已完成”的视觉效果。
3. **`/proc/locks` 属主的环境怪癖**：纯 fd 继承的锁，属主是调用 flock 的主进程，
   主进程被回收后在个别内核/沙箱可能显示 pid=0 或暂不列行（锁功能正常）。因此样例
   改为存活的压缩子进程自己加锁以稳定归属；清理完成判定也刻意只依赖登记 PID 的
   存活状态，不依赖 `/proc/locks` 是否仍有该 inode。
4. 单实例设计：内存队列与清理线程依赖单进程，未做多副本协调；`waitress`
   单进程多线程 + 一个调度线程，请勿横向扩副本。
5. 页面无鉴权，定位为内网/本机检修工具；暴露到网络前需自行加反向代理认证。
6. 任务状态文件保留最近 100 条（快照截断，文件仍在卷中），无自动归档；
   `/data/ready/*.json` 回执目前也不自动清理（体积很小）。
7. 未做完整 mock 单测套件；自动化以端到端 `smoke_test.py`、清理专项
   `test_cleanup_unit.py` 与 jsdom 网页脚本为主。jsdom 脚本在本次开发机的
   `/tmp/mylab/uittest/e2e.cjs`（依赖装在 `/tmp`），未放进仓库；如需入库可再补
   一个 `scripts/web_ui_check.mjs` 并在 package.json 固定 jsdom。
