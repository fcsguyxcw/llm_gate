from llm_gate.main import settings


def chat(model, **extra):
    return {"model": model, "messages": [{"role": "user", "content": "hi"}], **extra}


def test_success_returns_upstream_response_as_is(client):
    resp = client.post("/v1/chat/completions", json=chat("fake-ok", temperature=0.5, stream=False))

    assert resp.status_code == 200
    body = resp.json()
    assert body["choices"][0]["message"]["content"] == "hello from fake upstream"
    assert body["received_authorization"] == "Bearer test-key"


def test_optional_and_extra_fields_are_forwarded(client):
    # temperature 和 stream 在 OpenAI 接口里是可选的；tools 这类字段要原样转给上游
    tools = [{"type": "function", "function": {"name": "get_weather", "parameters": {}}}]
    resp = client.post("/v1/chat/completions", json=chat("fake-ok", tools=tools))

    assert resp.status_code == 200
    assert resp.json()["received_body"]["tools"] == tools


def test_upstream_5xx_becomes_502(client):
    resp = client.post("/v1/chat/completions", json=chat("fake-500", temperature=0.5, stream=False))

    assert resp.status_code == 502
    assert resp.json()["error"]["message"] == "fake upstream error"


def test_upstream_401_becomes_500(client):
    # 上游 key 无效是网关自己的配置错误，按 docs/decisions.md 返回 500
    resp = client.post("/v1/chat/completions", json=chat("fake-401", temperature=0.5, stream=False))

    assert resp.status_code == 500


def test_upstream_timeout_becomes_502(client, monkeypatch):
    monkeypatch.setattr(settings, "upstream_timeout", 0.2)

    resp = client.post("/v1/chat/completions", json=chat("fake-timeout", temperature=0.5, stream=False))

    assert resp.status_code == 502
    assert "error" in resp.json()


def test_upstream_unreachable_becomes_502(client, monkeypatch):
    # 端口 1 上没有服务，连接会被拒绝
    monkeypatch.setattr(settings, "upstream_base_url", "http://127.0.0.1:1")

    resp = client.post("/v1/chat/completions", json=chat("fake-ok", temperature=0.5, stream=False))

    assert resp.status_code == 502
    assert "error" in resp.json()


def test_stream_request_is_rejected_until_step_2(client):
    resp = client.post("/v1/chat/completions", json=chat("fake-ok", stream=True))

    assert resp.status_code == 501
