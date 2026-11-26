# NewsAgent Redis Streams 基准

测量网关入队命令序列、Worker 消费组、`XAUTOCLAIM` 回收，以及 mock 全管线。所有数字来自对一次性 Redis 容器的真实运行，原始记录在 `results/`。

## 容器

只使用本目录脚本启动的 `newsagent-bench-redis`（宿主机端口 `6390`）。不要动 `news-comment-redis`、`newsagent-tests-redis` 或任何 Docker volume。

```powershell
docker run -d --name newsagent-bench-redis -p 6390:6379 redis:7-alpine redis-server --appendonly yes
```

对比组把 `--appendonly yes` 换成 `--appendonly no`，并先 `docker rm -f newsagent-bench-redis`。测完删除这个容器。

## 运行

在仓库根目录、项目 `.venv` 下：

```powershell
.\.venv\Scripts\python.exe -m bench.run env
.\.venv\Scripts\python.exe -m bench.run probe
.\.venv\Scripts\python.exe -m bench.run enqueue --client project --tag project-aof-yes --appendonly yes --messages 1200 --runs 3 --concurrency 1,2
.\.venv\Scripts\python.exe -m bench.run enqueue --client persistent --tag persistent-aof-yes --appendonly yes --messages 20000 --runs 3 --concurrency 1,8,32
.\.venv\Scripts\python.exe -m bench.run consume --tag consume-persist-aof-yes --appendonly yes --messages 10000 --runs 3 --consumers 1,2,4,8
.\.venv\Scripts\python.exe -m bench.run recovery --tag recovery-persist-aof-yes --appendonly yes
.\.venv\Scripts\python.exe -m bench.run pipeline --tag pipeline-aof-yes --appendonly yes --jobs 20
```

本机若还有别的压测，跑负载前要先拿到锁，测完立刻放开。一次持锁跑完一个阶段（一整张并发表），目标短于 25 分钟。默认 `BENCH_EXTRA_ATTEMPTS=2`；这次矩阵用的是 `1`。

```powershell
New-Item -ItemType Directory (Join-Path (Get-Location) "bench\results\.bench-lock")
# ...测量...
Remove-Item (Join-Path (Get-Location) "bench\results\.bench-lock")
powershell -NoProfile -ExecutionPolicy Bypass -File bench\drive_matrix.ps1 -Phase project-aof-yes
powershell -NoProfile -ExecutionPolicy Bypass -File bench\drive_linux.ps1
```

`drive_matrix.ps1` 的阶段是 `project-aof-yes`、`persistent-aof-yes`、`persistent-aof-no`、`consume-aof-yes`、`recovery-aof-yes`、`pipeline-aof-yes`。它在整个阶段里持有一把锁。2026-11-25 有一次项目客户端、20000 条、并发 8 的入队在写出 JSON 前被结束（python 退出码 -1，包装进程约 1223 秒，死后 XLEN=19657，没有 traceback）。该次不是成功样本，原始说明在 `bench/results/raw/enqueue-aof-yes-c8-r1-external-kill.json`。

`probe` 的数字只用于检查命令序列和量级，不写入 `docs/benchmark.md` 的结果表。

## 测什么

- 入队命令序列与 `gateway/internal/api/handlers_jobs.go` 的 `saveAndEnqueue` 相同：`HSET`、`LPUSH`/`LTRIM`、事件 `XADD`、任务 `XADD`。一条消息 7 次 Redis 命令。
- 路径 A（`--client project`）：直接用 `worker/queue/redis_stream.py` 的 `RedisClient`，每条命令新建 TCP。Windows 上只跑能跑完的规模。2026-11-25 的完成规模是并发 1 和 2、每档 1200 条、3 次。2000 条在计数 1669 时 WinError 10048，没有跑完。代码拒绝 Windows 上超过 2500 条或并发大于 2 的 project 入队。`BENCH_ALLOW_LARGE_PROJECT=1` 只在非 Windows 上生效，给路径 C 用。不对 WinError 10048 做长时间重试。结果要带 TIME_WAIT 计数。
- 路径 B（`--client persistent`，默认）：`bench/persistent.py` 的 `PersistentRedisClient`，每个进程复用一条 TCP（`TCP_NODELAY`）。生产客户端不改。20000 条，并发 1/8/32，AOF on 与 off，3 次取中位数。
- 路径 C：`drive_linux.ps1`。Redis 容器不发布端口。Python 容器共享它的网络命名空间，项目客户端连 `127.0.0.1:6379`。单独的 Docker 桥接网络在大约 4032 条时耗尽临时端口，那次不是结果。
- 消费和恢复走路径 B。`XREADGROUP COUNT 1 BLOCK 5000` 后 `XACK`。`msgs/s` 是拉空速率。端到端延迟是 XADD 前的主机时间到 XACK 后，因此包含积压等待。service 延迟是读到消息之后到 ACK（含可选租约）的时间。
- 已放弃的跑法：project 客户端、20000 条、并发 8，在 Windows 打到 Docker 发布端口时被 TIME_WAIT / WinError 10048 卡住。该次不是结果。说明见 `bench/results/raw/enqueue-aof-yes-c8-r1-external-kill.json`。
- 恢复：子进程只 `XREADGROUP` 不 `XACK`，父进程 `TerminateProcess`。另一个消费者按 `worker/main.py` 的循环调用 `reclaim_pending` / `read_one`。空闲阈值用项目默认 15000ms，以及 5000ms、1000ms（配置下限）。另有一组租约：崩溃方 `acquire_job_lease` 后被杀且不释放。
- 管线：`go run` 等价的 gateway 二进制加两个 `python worker/main.py`，`LLM_BACKEND=mock`，关闭抓取和 Reddit。先跑 `scripts/load-test.js --users 2 --jobs 2 --agent-mode mock`，再跑 2 用户 × 10 个 job。

## 干扰

每组记录 WSL `/proc/loadavg`（`wsl.exe -e cat /proc/loadavg`）和 Windows `GetSystemTimes` 主机 CPU，并采样 `docker stats`。下面任一情况该组作废并重跑：

- 开跑前空载 CPU 比本次会话基线高 15 个点，或 loadavg(1) 比基线高 1.5
- 非本容器的 Docker CPU ≥ 30%
- 非本进程树里的 python/node/go/wrk/java/mysql 等压测进程 CPU 时间 ≥ max(8s, 0.25 × 墙钟)。浏览器和桌面进程不算干扰
- 测量期间 loadavg(1) 中位数 > 基线 + 本组 worker 数 + 4

负载本身抬高的 loadavg 会记在结果里，但不会仅因“比空载高”就重跑。
