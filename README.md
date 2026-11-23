# llm_gate

兼容 OpenAI 接口的 LLM 网关。

## 运行

```bash
cp .env.example .env   # 填上 UPSTREAM_API_KEY
uv run uvicorn llm_gate.main:app --port 8000
```

```bash
curl http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}]}'
```

## 测试

```bash
uv run pytest
```

测试用 `tests/fake_upstream.py` 当上游，通过 `model` 字段注入故障（`fake-timeout`、`fake-500`、`fake-401`），不会用到真实 key。
