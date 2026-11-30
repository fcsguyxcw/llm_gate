# llm_gate

兼容 OpenAI 接口的 LLM 网关。

## 运行

```bash
cp .env.example .env   # 填上 UPSTREAM_API_KEY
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

每个请求在 `usage_records` 表里记一行账，结算规则见 `docs/decisions.md`。

## 测试

```bash
uv run pytest
```

测试前先 `docker compose up -d`，测试用单独的 `llm_gate_test` 库和 Redis 的 15 号库（每个测试前清空）。上游是 `tests/fake_upstream.py`，通过 `model` 字段注入故障（见文件开头的列表），不会用到真实 key。
