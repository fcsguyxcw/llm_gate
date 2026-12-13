# llm_gate

![llm_gate](docs/images/hero.png)

一个兼容 OpenAI 接口的 LLM 网关，Python + FastAPI + Redis + PostgreSQL。业务方把模型请求发给它，它把请求流式转发给上游模型，并负责三件事：管住流量、挡住故障、记清费用。

核心代码约 700 行（`src/llm_gate/`），51 个测试。故障测试全部跑在一个可以注入故障的假上游上，不需要真实密钥。

## 一次请求经过什么

```mermaid
flowchart LR
    C[客户端] -->|POST /v1/chat/completions| A
    subgraph G[网关]
        A[鉴权<br/>按 key 的哈希查表] --> R[限流<br/>Redis Lua 原子判断<br/>RPM + TPM 预扣]
        R --> P[写一行账<br/>pending + 预估值]
        P --> U[选上游<br/>重试 · 换备用 · 熔断]
    end
    U -->|流式| M1[主上游]
    U -.->|失败时| M2[备用上游]
    M1 -->|SSE 一块一块| S[转发给客户端<br/>从流里取 usage]
    S --> F[结算<br/>账本按实际用量<br/>TPM 多退少补]
```

## 做了什么

| 部分 | 行为 | 测试 |
|---|---|---|
| 流式转发 | 上游来一块转一块（SSE）；客户端断开时立刻掐断上游；第一块之后上游断开、缺 `[DONE]` 或发来坏数据时，在流里补一个错误事件，不把截断的流伪装成正常结束 | `tests/test_forward.py` |
| 鉴权和记账 | 网关自己发 key，只存 SHA-256 哈希；每个请求在 PostgreSQL 记一行账，开始时先记预估值，结束时按上游报的 usage 结算；客户端中途断开按预估值收，上游出错不收 | `tests/test_billing.py` |
| 限流和配额 | 每个 key 的 RPM（固定窗口）和 TPM（令牌桶）在一个 Redis Lua 脚本里原子判断、一起扣减；按预估值预扣，结束时多退少补；超限返回 429 + `Retry-After`；Redis 挂了直接拒绝请求 | `tests/test_ratelimit.py`，含 50 个请求并发时不超发的测试 |
| 故障处理 | 超时、带抖动的退避重试、按路由换备用上游、每个上游一个熔断器（关闭 / 打开 / 半开）；重试和换备用时一个请求只预扣一次、只记一笔账；流式请求发出第一块后不再重试 | `tests/test_failover.py` |
| 压测 | 单进程在 300 个并发流内和直连上游一样快，低负载时首块延迟多约 15ms；定位并修掉了每次新建 httpx 客户端的 SSL 开销，容量提升约 3 倍 | [`bench/README.md`](bench/README.md) |

每个设计决策的问题、可选方案、选择、理由和代价，都记在 [`docs/decisions.md`](docs/decisions.md)，共 24 条。

## 压测结果

![压测结果](docs/images/bench.png)

- 原版每次尝试都新建 httpx 客户端，新建一个要 8ms CPU（创建 SSL 上下文、加载 CA 证书），单进程在约 90 个请求/秒时 CPU 跑满，内存 1.3GB。
- 改成共用一个 httpx 客户端（连接池）反而更慢：cProfile 显示，httpcore 连接池每次请求都要扫一遍所有连接，c=200 时 70% 的 CPU 花在这上面。
- 最终方案是每次仍然新建客户端，但共用一个 SSL 上下文：300 个并发流内成功率 100%，内存约 110MB。
- 过载时会崩：500 并发以上，新建连接挤满上游的监听队列，连接失败让熔断器误把健康的上游打开。

实验条件、排查过程和局限（比如假上游走的是 HTTP，没测到 TLS 握手的开销）见 [`bench/README.md`](bench/README.md)。

## 设计上的几个取舍

- **重试不重复计费**：预扣额度和写账本都放在重试循环外面，循环里试多少次都只扣一次、记一笔（`main.py` 里 `open_upstream` 前后）。
- **流式请求的重试边界**：第一块数据发给客户端之前，出错可以重试、可以换备用；发出之后只能在流里报错，否则客户端会收到两个开头。
- **预估值预扣**：流式请求的 usage 在流的最后才到。如果客户端读完回答、在 usage 到达前断开，就拿不到实际用量，所以开始时先按预估值记账、预扣额度，堵住这个漏洞。
- **Redis 挂了直接拒绝请求**，而不是放行：限流是用来保护上游和预算的，宁可短暂不可用，也不能放任超用。
- **熔断状态放在进程内存里**：简单，代价是多实例部署时每个实例各自判断。

## 运行

```bash
cp .env.example .env   # 在 ROUTES 里填上上游的 key
docker compose up -d   # 启动 Postgres 和 Redis
uv run python -m llm_gate.keys 我的名字   # 生成一个网关 key，明文只打印这一次
uv run uvicorn llm_gate.main:app --port 8000
```

```bash
curl http://127.0.0.1:8000/v1/chat/completions \
  -H 'Authorization: Bearer <上面生成的网关 key>' \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}]}'
```

`model` 填的是 `ROUTES` 里的逻辑名。网关按路由里的顺序尝试上游，失败时重试或换备用。

## 测试

```bash
docker compose up -d
uv run pytest
```

测试用单独的 `llm_gate_test` 库和 Redis 的 15 号库，每个测试开始前清空。上游是 `tests/fake_upstream.py`，通过 `model` 字段选择要注入的故障：超时、5xx、429、401/402、流到一半断开、流卡住、缺 `[DONE]`、坏 JSON 等，完整列表见文件开头。

## 不做什么

管理后台、注册登录、多租户计费、语义缓存、Kubernetes 和多机部署。

## 目录

```
src/llm_gate/
  main.py        请求入口：鉴权、限流、记账、流式转发和结算
  upstream.py    上游调用：重试、换备用、熔断
  ratelimit.py   RPM + TPM 的 Redis Lua 脚本
  db.py          key 和账本（PostgreSQL）
  config.py      配置和路由表
tests/           测试和可注入故障的假上游
bench/           压测脚本、原始结果和报告
docs/            设计决策和图片
```
