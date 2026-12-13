# 压测报告

问题：网关自身带来多少额外延迟？单进程能撑多少并发流式请求？瓶颈在哪？过载时会发生什么？

## 结论

1. **额外延迟**：低负载（c=1～10）时，网关让首个内容块晚到约 15～18ms（p50），总耗时多约 10～20ms。
2. **容量**：单进程网关在 **300 个并发流**内成功率 100%，吞吐和直连假上游一致（每个流约 1 秒，所以 300 并发 ≈ 262 个请求/秒）。到 500 并发时 CPU 跑满，TTFT p99 升到 4.5 秒。
3. **瓶颈**：原版每次尝试都新建 httpx 客户端，新建一个要 8ms CPU（创建 SSL 上下文、加载 CA 证书），网关在约 **90 个请求/秒**时 CPU 跑满，内存涨到 1.3GB。改成共用一个 SSL 上下文后，新建只要 0.08ms，同一台机器上容量提升约 3 倍，内存降到约 110MB。
4. **过载时会崩**：500 并发以上，网关每秒向上游新建几百个连接，挤满了上游的监听队列（macOS `somaxconn` = 128），连接失败让**熔断器把健康的上游打开**，之后 30 秒所有请求都直接返回 503。1000 并发时成功率不到 16%（两次运行分别是 16% 和 0.6%，取决于熔断器什么时候打开）。按决策没有加全局并发上限，见 `docs/decisions.md`「全局并发上限」。

## 实验条件

| 项 | 值 |
|---|---|
| 机器 | Apple M5，10 核，24GB，macOS 27.2.1 |
| 软件 | Python 3.13.16，FastAPI 0.163.1，uvicorn 0.54.0（asyncio 事件循环，没装 uvloop），httpx 0.28.1，httpcore 1.0.9，asyncpg 0.32.0，redis-py 8.2.0 |
| 依赖服务 | Postgres 17.12 和 Redis 7 在 Docker（OrbStack）里，端口映射到本机 |
| 进程 | 网关、假上游、压测端各 1 个进程，都在同一台机器上 |
| 上游 | `tests/fake_upstream.py` 的 `fake-bench` 模型：HTTP（不是 HTTPS），流式发 20 块，每块间隔 50ms，最后发 usage 和 `[DONE]`，一个流约 1 秒 |
| 负载 | `bench/load.py`，闭环：c 个 worker 各自不停地发流式请求，读到 `[DONE]` 才算成功。先预热 3 秒，再测 15 秒。每档只跑 1 次 |
| 额度 | 压测 key 的 RPM 设为 1000 万、TPM 设为 10 亿，不会被限流 |
| 指标 | ok/s：每秒成功完成的请求数；TTFT：收到第一个内容块的时间；CPU、RSS、文件描述符数：每 0.5 秒用 ps/lsof 采样网关进程，取峰值 |

直连对照组（压测端直接打假上游）在 1000 并发时到 575/s 封顶，此时假上游 CPU 只有 41%，所以封顶的是 Python 压测端自己。这就是本次测量的上限，超过 500/s 的结论不可靠。

## 结果

最终版本（共用 SSL 上下文），原始数据见 `results/4_final.jsonl`：

| 并发 | 直连 ok/s | 网关 ok/s | 成功率 | 网关 TTFT p50 / p99（ms） | 直连 TTFT p50 / p99（ms） | 网关 CPU 峰值 | 网关 RSS |
|---|---|---|---|---|---|---|---|
| 1 | 0.9 | 0.9 | 100% | 69 / 81 | 54 / 57 | 3% | 70MB |
| 10 | 9.4 | 9.4 | 100% | 75 / 106 | 57 / 68 | 12% | 72MB |
| 50 | 46.7 | 44.9 | 100% | 88 / 135 | 66 / 96 | 28% | 77MB |
| 100 | 93.9 | 89.0 | 100% | 92 / 185 | 75 / 111 | 52% | 91MB |
| 200 | 182.0 | 180.8 | 100% | 78 / 293 | 85 / 132 | 83% | 107MB |
| 300 | – | 261.8 | 100% | 120 / 431 | – | 92% | 112MB |
| 500 | 417.7 | 236.8 | 96.5% | 633 / 4506 | 163 / 328 | 99% | 119MB |
| 1000 | 574.7 | 0.9 | 0.6% | – | 547 / 852 | 47% | 128MB |

1000 并发时网关 CPU 只有 47%：熔断器已经打开，绝大多数请求在门口就被 503 拒掉了。

## 怎么找到瓶颈的

c=200 时三个版本的对比（原始数据在 `results/`）：

| 版本 | ok/s | TTFT p99 | CPU 峰值 | RSS 峰值 |
|---|---|---|---|---|
| 1. 原版：每次尝试新建 httpx 客户端 | 86.2 | 2357ms | 100% | 1105MB |
| 2. 所有请求共用一个 httpx 客户端（连接池） | 62.7 | 5952ms | 74% | 93MB |
| 3. 每次新建客户端，共用 SSL 上下文（最终版本） | 183.1 | 296ms | 81% | 112MB |

1. **原版**：c=100 时 CPU 已经 98%，吞吐停在约 86/s，内存随并发上涨（c=10 时 155MB，c=200 时 1.1GB）。单独测 `httpx.AsyncClient()`：新建一个要 8.1ms，单核一秒最多建约 120 个，和饱和点对得上。
2. **共享连接池**：内存问题解决了，吞吐却更低。排查过程：
   - 怀疑 Postgres 连接池（默认 10 个连接），开到 50 后没有改善，排除；
   - 给每个阶段计时：c=200 时查 key 和写账的 p95 约 2 秒，看起来像数据库慢；
   - 关掉 Postgres 同步提交，没有改善，排除 WAL 刷盘；
   - 把 Postgres 和 Redis 调用都换成空函数，c=200 时仍然只有 45/s，所以瓶颈不在存储，在网关自己的 HTTP 部分；前面看到的数据库慢，其实是事件循环被占住后，回调排队造成的；
   - cProfile（`results/2_shared_pool_cprofile.txt`，存储换成空函数时采的）：httpcore 连接池的 `_assign_requests_to_connections` 占了 15.4 秒 CPU 里的 10.7 秒，`is_idle` 被调用了 4259 万次。连接池每有一个请求进出，就要把所有连接扫一遍、逐个检查 socket，并发越高越慢。
3. **共用 SSL 上下文**：新建客户端降到 0.08ms，每个客户端只有一个连接，不需要扫池子。代价和选择理由见 `docs/decisions.md`「网关怎么向上游发请求」。

## 局限

- 上游是本机的 HTTP 假上游。真实上游走 HTTPS，最终版本不复用连接，每个请求都要多一次 TCP+TLS 握手，这部分额外延迟没有测到。
- 每档只跑 1 次，没有重复测量和置信区间。1000 并发那档两次运行差别很大（37/s 和 0.9/s）。
- 压测端、网关、假上游、Docker 都在同一台机器上，会互相抢 CPU；压测端是单进程 Python，超过约 500/s 时它自己就是瓶颈。
- 只测了流式请求，形状固定（20 块 × 50ms）。真实模型的输出更长、更不均匀。
- 闭环负载（每个 worker 等上一个请求结束才发下一个），不是按固定到达率发请求；过载时闭环负载会自动降低压力，所以会低估排队的严重程度。

## 复现

不需要真实密钥。

```bash
docker compose up -d
docker compose exec -T postgres psql -U llm_gate -d llm_gate -c "CREATE DATABASE llm_gate_bench"

export ROUTES='{"bench":[{"name":"fake","base_url":"http://127.0.0.1:9000","api_key":"x","model":"fake-bench"}]}'
export DATABASE_URL=postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate_bench
export REDIS_URL=redis://127.0.0.1:6379/1

uv run uvicorn tests.fake_upstream:app --port 9000 --log-level warning &
uv run uvicorn llm_gate.main:app --port 8000 --log-level warning &
uv run python -m llm_gate.keys bench        # 记下打印出来的 key
docker compose exec -T postgres psql -U llm_gate -d llm_gate_bench \
  -c "UPDATE api_keys SET rpm_limit=10000000, tpm_limit=1000000000"

GW_PID=$(pgrep -f "python.*uvicorn llm_gate.main")
FAKE_PID=$(pgrep -f "python.*uvicorn tests.fake_upstream")
for c in 1 10 50 100 200 300 500 1000; do
  uv run python bench/load.py --url http://127.0.0.1:9000/chat/completions --model fake-bench -c $c --pid $FAKE_PID
  uv run python bench/load.py --url http://127.0.0.1:8000/v1/chat/completions --model bench --key <上面的 key> -c $c --pid $GW_PID
done
```

注意：网关每档之间不会重启，一旦熔断器在高并发档被打开，会影响接下来 30 秒内的请求。
