# 压测与演示记录

本文档用于记录 NewsAgent 的本地压测方式。目标不是声称生产级吞吐，而是让异步链路、缓存效果、多 Worker 分发和失败行为可以被稳定复现。

## 压测目标

压测要回答四个问题：

1. `/app` 提交任务后，HTTP 请求是否能快速返回 `job_id`。
2. Worker 是否能在后台处理多个任务。
3. 多 Worker 场景下，任务是否会被不同 consumer claim。
4. 缓存、retry、dead-letter 等状态是否能被 `/ops` 看见。

## 推荐命令

基础本地演示：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

`mock` 模式不调用真实 LLM，最适合重复演示。

`npm start` 默认已经启动两个 Worker。也可以手动分别开两个终端：

```powershell
$env:WORKER_CONSUMER="worker-1"; python worker/main.py
```

```powershell
$env:WORKER_CONSUMER="worker-2"; python worker/main.py
```

然后运行：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

输出中应包含：

- 每个 job 的 `claimed_by`
- worker distribution 汇总
- completed / failed / timeout 数量

如果只想启动一个 Worker 调试，可在 `.env` 中设置：

```env
WORKER_COUNT=1
```

## 可选命令

更多并发：

```powershell
node scripts/load-test.js --users 3 --jobs 3 --agent-mode mock
```

只验证一个真实 LLM 阶段：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode single_llm
```

完整真实链路：

```powershell
node scripts/load-test.js --users 1 --jobs 1 --agent-mode full_llm
```

使用 `full_llm` 前必须确认 API key、代理、超时和预算配置都可用。

## 建议记录指标

每次压测建议记录：

| 指标 | 含义 |
|---|---|
| `users` | 模拟用户数 |
| `jobs_per_user` | 每个用户提交任务数 |
| `agent_mode` | `mock` / `single_llm` / `full_llm` |
| `avg_latency_ms` | 平均完成耗时 |
| `p95_latency_ms` | 较慢任务体验 |
| `completion_rate` | 完成率 |
| `cache_hit_rate` | 缓存命中率 |
| `dead_letter_count` | 死信数量 |
| `worker_distribution` | 多 Worker 分发情况 |
| `notes` | 环境、异常和观察 |

也可以补充：

- `llm_backend`
- `reddit_search_enabled`
- `semantic_cache_threshold`
- Redis / Worker 是否已经 warm up

## 记录模板

| 日期 | 模式 | 用户数 | 每用户任务 | 平均耗时 | P95 耗时 | 完成率 | 缓存命中 | 死信 | Worker 分布 | 备注 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| 2026-11-25 | mock | 2 | 2 | 288 | 321 | 1 | 0 | 0 | worker-1: 2, worker-2: 2 | 实测。n=4，nearest-rank P95 就是最大样本。延迟取 job hash 的 latency_ms。缓存关闭，命中率为 0。 |

纯文本模板：

```text
日期：
agent_mode：
users：
jobs_per_user：
avg_latency_ms：
p95_latency_ms：
completion_rate：
cache_hit_rate：
dead_letter_count：
worker_distribution：
环境说明：
观察：
```

## 如何解读结果

### 平均耗时

平均耗时用于描述整体速度，但异步系统里平均值容易掩盖慢尾。演示时不要只讲平均值。

### P95 耗时

P95 更接近“较慢用户会感觉怎样”。如果 P95 很高，优先检查真实 LLM、Reddit 网络、重试和外部站点抓取。

### 完成率

本地演示最重要的是完成率。完成率下降时，先判断是：

- Redis / Worker 环境问题。
- 外部 API 或代理问题。
- retry / dead-letter 路径问题。
- 输入数据导致抓取失败。

### 缓存命中率

缓存命中率用于说明重复提交时是否减少了外部调用。比较 cold run 和 warm run 时很有用。

### 死信数量

非零死信说明有任务超过最大重试次数，应该打开 `/ops` 查看 `dead_lettered` 任务、warnings 和 `last_error`。

### Worker 分布

多 Worker 演示时，`claimed_by` 不一定绝对平均，但应能看到不同 consumer claim 到任务。若始终只有一个 Worker，检查：

- 是否真的启动了多个 Worker 进程。
- `WORKER_CONSUMER` 是否不同。
- 是否共享同一个 `JOB_GROUP`。
- 任务数量是否太少。

## 面试表述

这个压测的重点不是“每秒多少 QPS”，而是证明系统具备异步任务系统的基本行为：

- 请求快速入队。
- 慢任务后台执行。
- 任务状态可追踪。
- 失败可重试和进死信。
- 多 Worker 可横向处理多个 job。

## 实测结果（Redis Streams 队列基准）

测量日 2026-11-25。下面每张表的中位数是三次里该指标各自排序后的中间值，三次之间不要求来自同一次运行。完整精度在对应 JSON。展示值做了四舍五入。`bench/results/probe.json` 只检查命令序列，不进入这些表。

### 环境

- 主机：Intel Core Ultra 7 255HX，WMI `NumberOfCores` 20，`NumberOfLogicalProcessors` 20，物理内存 33737986048 字节。Windows。Python 3.14.2（仓库 `.venv`），Go 1.25.6，Node v24.13.0。
- Docker Desktop 29.9.3。Linux VM：`CPUs=20`，`MemTotal=8324816896`，内核 `6.6.87.2-microsoft-standard-WSL2`。
- Redis 7.4.8，镜像 `redis:7-alpine`，不挂 volume。`appendfsync everysec`，`save 3600 1 300 100 60 10000`，`protected-mode no`，`maxmemory 0`。Windows 路径把容器 6379 发布到 `127.0.0.1:6390`，容器名 `newsagent-bench-redis`。
- 流 `news_comment_jobs`，消费组 `ai_workers`。`XREADGROUP COUNT 1 BLOCK 5000`。项目默认 `reclaim_min_idle_ms` 15000，`reclaim_batch_size` 10。
- 每组同时记 WSL `/proc/loadavg` 和 Windows `GetSystemTimes` 主机 CPU。开跑前 CPU 比基线高 15 个点、loadavg(1) 比基线高 1.5、别的容器 CPU ≥ 30%，或非本进程树的压测进程吃掉大块 CPU，该次作废。测量期间 loadavg(1) 中位数要超过「基线 + 本组 worker 数 + 4」才算干扰。下面被采纳的运行 `interference` 都是 false。负载自己抬高的 CPU 留在表外说明里，没有因此重跑。

### 方法

一条入队按网关 `saveAndEnqueue` 发 7 条命令：`HSET`、`LPUSH`/`LTRIM`（全局和 client）、事件 `XADD`、任务 `XADD`。生产客户端 `worker/queue/redis_stream.py` 的 `RedisClient.command()` 每条命令 `socket.create_connection()`，用完就关。这次没有改这个文件。

- 路径 A：项目客户端，Windows 连 Docker 发布端口。并发 1 和 2，每档 1200 条，AOF on，3 次。2000 条在第 1669 条出现 WinError 10048（`runs.csv` 里 msgs/s × wall_s = 1669），没有跑完。20000 条、并发 8 的同路径在超过 16 分钟后被结束，死后 XLEN=19657，记为放弃，见 `bench/results/raw/enqueue-aof-yes-c8-r1-external-kill.json`。
- 路径 B：`bench/persistent.py` 的 `PersistentRedisClient`，每个进程一条 TCP，`TCP_NODELAY`，命令序列与网关相同。20000 条，并发 1/8/32，AOF on 与 off。消费和恢复也走这条客户端。
- 路径 C：`redis:7-alpine` 容器 `newsagent-bench-redis-linux` 不发布端口、不挂 volume。Python 3.12.16（`python:3.12-alpine`）用 `--network container:newsagent-bench-redis-linux` 共享网络命名空间，项目客户端连 `127.0.0.1:6379`（Linux 回环）。`ip_local_port_range=32768 60999`，`tcp_tw_reuse=2`（仅回环可复用 TIME_WAIT），`tcp_fin_timeout=60`。同一条桥接网络、各自命名空间的试跑在 4032/20000 处 `Errno 99 Address not available`，TIME_WAIT 28231，没有作为吞吐结果。容器内 `/proc/stat` 与 `/proc/loadavg` 是 Docker VM 的；Windows 主机 CPU 由宿主机 `bench/host_sample.py` 按运行窗口对齐。
- 百分位是 nearest-rank：`rank = ceil(p/100*n)`，取排序后第 rank 个。入队耗时只含 7 条命令，不含跑前等待 TIME_WAIT 回落的时间。
- 消费：先把 10000 条 XADD 进流，再 `XREADGROUP` + `XACK`。`msgs/s` 是拉空速率，分母到最后一条 ACK，不含尾部 BLOCK。端到端是 XADD 前的主机时间到 XACK，包含积压等待。service 是 `XREADGROUP` 返回之后，经可选租约，到 `XACK` 返回。租约是 `SET NX PX` 加比较删除的 `EVAL`。
- 恢复：崩溃消费者读完 N 条不 ACK 后被 `TerminateProcess`。另一个消费者按 `worker/main.py` 的循环 `reclaim_pending`，空了就 `read_one`（BLOCK 5000）。N=100/1000 每个空闲阈值 3 次，N=10000 每个阈值 1 次。另有租约用例：N=100，`min_idle=1000`，崩溃方拿到 TTL 8000 ms 的租约后被杀且不释放。
- 全管线：`go build` 的 gateway 加两个 `worker/main.py`。`LLM_BACKEND=mock`，`LLM_REAL_CALL_BUDGET=0`，关闭抓取、Reddit 和出图。先跑 `node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock --cache false --reddit false`，再跑 2 用户 × 10 个 job。延迟取 worker 写入 job hash 的 `latency_ms`。日志里没有 `api.siliconflow`、`api.openai.com`、`reddit.com`、`r.jina.ai`。

### 入队

路径 A。1200 条，AOF on，项目客户端，Windows → `127.0.0.1:6390`。三次都 `count=xlen=1200`，重试 0。1200×7=8400，测完 TIME_WAIT 为 8402 或 8403。JSON：`bench/results/enqueue-project-aof-yes.json`。

| 并发 | msgs/s | p50 ms | p99 ms | 三次 msgs/s |
|---:|---:|---:|---:|---|
| 1 | 23.4 | 41.20 | 97.47 | 25.90 / 23.40 / 22.52 |
| 2 | 42.3 | 45.85 | 106.79 | 41.11 / 43.62 / 42.31 |

路径 B。20000 条，每进程一条 TCP。三次都 `count=xlen=20000`，重试 0。JSON：`enqueue-persistent-aof-yes.json`、`enqueue-persistent-aof-no.json`。

| AOF | 并发 | msgs/s | p50 ms | p99 ms | 三次 msgs/s |
|---|---:|---:|---:|---:|---|
| on | 1 | 335.2 | 2.88 | 5.04 | 329.57 / 335.18 / 338.67 |
| on | 8 | 1833.2 | 4.24 | 6.51 | 1833.23 / 1797.55 / 1850.63 |
| on | 32 | 4521.0 | 6.78 | 10.53 | 4524.70 / 4521.00 / 4493.27 |
| off | 1 | 335.5 | 2.82 | 5.44 | 335.46 / 334.97 / 339.09 |
| off | 8 | 1876.9 | 4.13 | 6.17 | 1876.94 / 1871.15 / 1908.45 |
| off | 32 | 4669.0 | 6.53 | 10.15 | 4669.00 / 4637.44 / 4679.91 |

AOF on 的 `aof_current_size` 不是单调的。并发 1 的三次是 22474570、44949117、11170364 字节，中间发生了 AOF rewrite。`appendfsync everysec`。并发 32 时 Windows 主机 CPU 中位数约 70%，WSL loadavg(1) 中位数 0.53–0.78，干扰判定为 false。TIME_WAIT 在复用连接后只有几十到大约 140，来自进程自己的套接字，不是 14 万条短连接。

路径 C。20000 条，AOF on，项目客户端，Linux 回环。三次都 `count=xlen=20000`。JSON：`enqueue-linux-lo-project-aof-yes.json`。环境说明在 `linux-loopback-env.txt`。

| 并发 | msgs/s | p50 ms | p99 ms | 三次 msgs/s | 跑完时连向 6379 的 TIME_WAIT |
|---:|---:|---:|---:|---|---|
| 1 | 1172.7 | 0.76 | 2.16 | 1172.72 / 1080.43 / 1196.59 | 14116 / 14116 / 14116 |
| 8 | 2557.0 | 1.86 | 14.37 | 2572.74 / 2393.19 / 2557.02 | 24731 / 24674 / 24498 |
| 32 | 2618.8 | 7.87 | 38.11 | 2618.79 / 2528.13 / 2620.22 | 26396 / 26688 / 26512 |

回环并发 1 的三次，Windows 主机 CPU 中位数约 15%–19%，VM `/proc/stat` CPU 中位数约 6%。并发 32 的窗口里主机 CPU 约 62%–71%（样本只有 1–2 个，因为单次只有几秒），VM loadavg(1) 2.40–3.43。`newsagent-tests-redis` 与 `webserver-mysql` 的采样 CPU 最高 4.3% 和 0.8%。干扰判定为 false。

桥接网络的失败试跑留在 `bench/results/raw/enqueue-linux-loopback-project-aof-yes-c1-a1.json` 和 `a2`。两次都在 4032/20000 停止，墙钟约 23.5 秒，未完成，不进入上表。

### 消费

10000 条，路径 B，AOF on，3 次。每次 `ack_count=10000`，`pending=0`。JSON：`consume-consume-persist-aof-yes.json`。端到端包含预填积压，所以是秒级；service 是处理本身。

无租约：

| 消费者 | msgs/s | 端到端 p50 ms | 端到端 p99 ms | service p50 ms | service p99 ms | 三次 msgs/s |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 1124.7 | 6631.6 | 8850.1 | 0.393 | 0.948 | 1124.66 / 1125.37 / 1119.64 |
| 2 | 2039.7 | 4543.4 | 4916.4 | 0.424 | 1.042 | 2039.68 / 2032.00 / 2054.93 |
| 4 | 3466.9 | 3777.9 | 4319.6 | 0.501 | 0.948 | 3272.61 / 3565.73 / 3466.85 |
| 8 | 5483.2 | 3234.2 | 4416.4 | 0.618 | 1.274 | 5576.60 / 5483.23 / 5323.38 |

含租约（`SET NX PX` + `EVAL` 释放）：

| 消费者 | msgs/s | 端到端 p50 ms | 端到端 p99 ms | service p50 ms | service p99 ms | 三次 msgs/s |
|---:|---:|---:|---:|---:|---:|---|
| 1 | 571.1 | 11199.9 | 17388.3 | 1.182 | 2.713 | 554.33 / 596.06 / 571.08 |
| 2 | 1039.1 | 6981.7 | 9581.9 | 1.275 | 2.889 | 1024.06 / 1039.12 / 1051.53 |
| 4 | 1815.2 | 4872.9 | 5518.2 | 1.506 | 2.849 | 1815.24 / 1894.99 / 1735.15 |
| 8 | 2943.6 | 3881.1 | 4618.4 | 1.815 | 3.299 | 2943.60 / 2871.66 / 2988.68 |

### 故障恢复

路径 B，AOF on。每条都 `ack_count=N`，`pending=0`，`xlen=N`，`no_loss=true`，`unexpected_new=0`。普通用例里每条消息投递 2 次（崩溃方读一次，`XAUTOCLAIM` 再投一次），`extra_deliveries=N`，`max_deliveries_per_id=2`。JSON：`recovery-recovery-persist-aof-yes.json`。

| N | min idle ms | 次数 | 首次回收中位 ms | 全部 ACK 中位 ms |
|---:|---:|---:|---:|---:|
| 100 | 15000 | 3 | 15125 | 15182 |
| 100 | 5000 | 3 | 5102 | 5152 |
| 100 | 1000 | 3 | 5097 | 5155 |
| 1000 | 15000 | 3 | 15150 | 15622 |
| 1000 | 5000 | 3 | 5044 | 5503 |
| 1000 | 1000 | 3 | 5097 | 5554 |
| 10000 | 15000 | 1 | 15082 | 19531 |
| 10000 | 5000 | 1 | 5071 | 9575 |
| 10000 | 1000 | 1 | 45 | 4646 |

N≤1000 且空闲阈值 1000 ms 时，首次回收仍约 5.1 秒。循环在 `XAUTOCLAIM` 为空后进入 `read_one` 的 BLOCK 5000，所以 1000 ms 和 5000 ms 的首次回收都落在大约 5 秒。N=10000、空闲 1000 ms 时，读完 10000 条已经超过 1 秒，最早的 pending 马上可以被收，首次回收 45 ms，全部 ACK 用了 4646 ms。

租约用例（N=100，idle 1000，TTL 8000，1 次）：`ack_count=100`，`pending=0`，`process_invocations=100`，`unique_processed=100`，`duplicate_processing=0`，`lease_busy=100`。`extra_deliveries=200`，`max_deliveries_per_id=3`：崩溃方读一次，租约仍在时 `XAUTOCLAIM` 一次且不 ACK，租约过期后再回收并 ACK。首次回收 5084 ms，全部完成 10356 ms。

### mock 全管线

AOF on，gateway 二进制 + `worker-1` / `worker-2`。`interference=false`，死信流长度 0，`llm_real_calls_used=0`，`llm_mode` 全是 mock。JSON：`pipeline-pipeline-aof-yes.json`。

官方 `load-test.js`：2 用户 × 2 job，4 条 `latency_ms` 为 266、321、301、264。平均 288 ms，P95 321 ms。n=4 时 nearest-rank 的 P95 就是最大值。完成率 1，缓存命中率 0（四条都是 `miss`，精确缓存和语义缓存都关着），死信 0，`worker-1: 2`，`worker-2: 2`。脚本墙钟 1.129 秒，里面包含 HTTP 轮询；上表和示例行用的是 job hash 的 `latency_ms`。这行已经填进上面的记录模板。

较大的一轮：2 用户 × 10 job，共 20 条。平均 293.2 ms，P95 325.0 ms（n=20，rank = ceil(0.95×20) = 19）。完成率 1，缓存命中率 0，死信 0，`worker-1: 10`，`worker-2: 10`。从提交到全部完成的墙钟 3.767 秒，5.31 job/s。测量期间 WSL loadavg(1) 中位数 0.01，主机 CPU 中位数 16.6%。

### 结论

Windows 打到 Docker 发布端口、并且每条命令新建 TCP 时，并发 1 的中位吞吐是 23.4 条/秒，p50 41.2 ms。1200 条会留下大约 8400 个 TIME_WAIT。这就是 2000 条和 20000×并发 8 跑不完的原因。

同一组 Redis 命令改成每进程复用一条 TCP 之后，并发 1 的中位吞吐是 335.2 条/秒（AOF on）和 335.5 条/秒（AOF off），p50 约 2.8 ms。并发 32 是 4521 与 4669 条/秒。AOF on/off 在这个规模上差几个百分点。连接复用把 TIME_WAIT 从数千降到几十。

Linux 回环上，项目客户端也能跑完 20000 条。并发 1 的中位吞吐是 1172.7 条/秒，p50 0.76 ms。并发升到 32 只到 2618.8 条/秒，因为每条消息仍然要建 7 次连接；同一台机器上复用连接的并发 32 是 4521 条/秒。发布端口上的建连成本，和「每条命令一条新 TCP」是两件不同的事。

消费拉空速率从 1 个消费者的 1125 条/秒升到 8 个的 5483 条/秒。无租约时 service p50 在 0.39–0.62 ms。加上租约后拉空大约降到一半，service p50 升到 1.18–1.81 ms。端到端延迟包含预填积压。

故障恢复没有丢消息：ACK 数等于入队数，pending 清零。普通崩溃会把每条消息再投递一次。租约用例里每条 job 只被成功处理一次，`duplicate_processing=0`。小 N 上，1000 ms 空闲阈值被 BLOCK 5000 盖住，首次回收约 5.1 秒；15000 ms 阈值约 15.1 秒。

mock 全管线 4 个 job 全部完成，两个 worker 各领 2 个，平均 288 ms。20 个 job 时两个 worker 各领 10 个，5.31 job/s。

### 局限性

这些数字来自一台 Windows 主机上的 Docker Desktop。Redis 跑在 WSL2 虚拟机里。路径 A/B 的客户端在 Windows 上，经过发布端口。路径 C 的客户端和 Redis 在同一个 Linux 网络命名空间的回环上。

项目客户端每条命令新建连接。`PersistentRedisClient` 只在 `bench/` 里，打开了 `TCP_NODELAY`，生产代码没有这条路径。

LLM 全部是 mock，抓取和 Reddit 关闭，没有调用付费 API。队列数字和 mock 管线数字都不代表接上真实 LLM、抓取或 Reddit 之后的端到端耗时。示例行的 288 / 321 ms 是 4 个 mock job 的 worker 延迟。

消费的端到端包含把 10000 条先堆进流再拉空的等待。service 才是单条处理时间。恢复计时含 BLOCK 5000 的量化，也含租约 TTL。

AOF 是 `appendfsync everysec`。跑的过程中 Redis 自己 rewrite，所以 `aof_current_size` 会下降。默认 RDB `save` 规则还在，没有用 `CONFIG SET save ""`。

路径 C 在每次正式计时前最多等 60 秒让 TIME_WAIT 下降（`BENCH_TIME_WAIT_MAX_S=60`）。这段等待不在 msgs/s 里。结果里的 TIME_WAIT 是外端口等于 6379 的套接字；全部 TIME_WAIT（含 Redis 侧）在 60 秒到点时仍可能高于 1500。桥接网络那组没有跑完。

已放弃或失败的运行留在 `runs.csv` 和 `raw/`，`accepted=false`，不进中位数。包括 WinError 10048 的 20000×并发 8、2000 条项目客户端，以及 Linux 桥接网上的 Errno 99。
