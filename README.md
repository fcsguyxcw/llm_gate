# llm_gate

兼容 OpenAI 接口的 LLM 网关（Python + FastAPI + Redis + PostgreSQL）。业务方把模型请求发给它，它转发到上游模型，并管住流量、故障和费用。

## 做了什么

| 部分 | 行为 | 测试 |
|---|---|---|
| 流式转发 | 上游来一块转一块（SSE）；客户端断开时掐断上游；上游中途出错时在流里补一个错误事件 | `tests/test_forward.py` |
| 鉴权和记账 | 网关自己发 key，只存哈希；每个请求在 PostgreSQL 记一行账，先记预估值，结束时按实际 usage 结算 | `tests/test_billing.py` |
| 限流和配额 | 每个 key 的 RPM（固定窗口）和 TPM（令牌桶）在一个 Redis Lua 脚本里原子判断、扣减；按预估值预扣，结束时多退少补；超限返回 429 + `Retry-After` | `tests/test_ratelimit.py`，含并发下不超发的测试 |
| 故障处理 | 超时、重试（带抖动的退避）、按路由换备用上游、每个上游一个熔断器；重试和换备用时一个请求只预扣一次、只记一笔账；流式请求发出第一块后不再重试，之后流断开、缺 `[DONE]` 或收到坏数据时，补一个错误事件并按失败结算 | `tests/test_failover.py`，用可注入故障的假上游 |
| 压测 | 单进程在 300 个并发流内和直连一样快，低负载时多出约 15ms 首块延迟；找到并修掉了每次新建 httpx 客户端的 SSL 开销，容量提升约 3 倍；记录了 500 并发以上的崩塌过程 | `bench/README.md` |

每个设计决策的问题、方案、理由和代价记在 `docs/decisions.md`。


## 运行

```bash
cp .env.example .env   # 在 ROUTES 里填上上游的 key
docker compose up -d   # 起 Postgres 和 Redis
uv run python -m llm_gate.keys 我的名字   # 生成一个网关 key，明文只打印这一次
uv run uvicorn llm_gate.main:app --port 8000
```

```bash
curl http://127.0.0.1:8000/v1/chat/completions \
  -H 'Authorization: Bearer <上面生成的网关 key>' \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}]}'
```

`model` 是 `ROUTES` 里的逻辑名。网关按路由的顺序尝试上游，失败时重试或换备用，每个上游有自己的熔断器。

每个请求在 `usage_records` 表里记一行账（重试和换备用也只记一行），结算规则见 `docs/decisions.md`。

## 测试

```bash
uv run pytest
```

测试前先 `docker compose up -d`，测试用单独的 `llm_gate_test` 库和 Redis 的 15 号库（每个测试前清空）。上游是 `tests/fake_upstream.py`，通过 `model` 字段注入故障（见文件开头的列表），不会用到真实 key。
