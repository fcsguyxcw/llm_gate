import json

import pytest

from llm_gate.main import settings
from tests.fake_upstream import stream_state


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


def test_stream_forwards_sse_chunks(client):
    with client.stream("POST", "/v1/chat/completions", json=chat("fake-ok", stream=True)) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/event-stream")
        lines = [line for line in resp.iter_lines() if line]

    assert lines == [
        'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}',
        'data: {"choices":[{"index":0,"delta":{"content":" world"}}]}',
        "data: [DONE]",
    ]


def test_stream_upstream_errors_keep_correct_status(client):
    assert client.post("/v1/chat/completions", json=chat("fake-400", stream=True)).status_code == 400
    assert client.post("/v1/chat/completions", json=chat("fake-500", stream=True)).status_code == 502
    assert client.post("/v1/chat/completions", json=chat("fake-401", stream=True)).status_code == 500
    assert client.post("/v1/chat/completions", json=chat("fake-402", stream=True)).status_code == 500


def test_stream_upstream_timeout_and_unreachable_become_502(client, monkeypatch):
    monkeypatch.setattr(settings, "upstream_timeout", 0.2)
    assert client.post("/v1/chat/completions", json=chat("fake-timeout", stream=True)).status_code == 502

    monkeypatch.setattr(settings, "upstream_base_url", "http://127.0.0.1:1")
    assert client.post("/v1/chat/completions", json=chat("fake-ok", stream=True)).status_code == 502


def test_stream_client_disconnect_aborts_upstream(client):
    # 客户端读到第一块数据就退出 with 块断开连接，假上游应当立即被中断，不会发完 20 块
    with client.stream("POST", "/v1/chat/completions", json=chat("fake-stream-slow", stream=True)) as resp:
        assert resp.status_code == 200
        for line in resp.iter_lines():
            if line:
                break  # 客户端只读第一块就断开

    assert stream_state["closed"].wait(timeout=0.3), "客户端断开后，网关没有及时关闭上游连接"
    assert stream_state["chunks_sent"] < 10, f"上游继续多发了太多块：{stream_state['chunks_sent']}"


@pytest.mark.parametrize("model", ["fake-stream-break", "fake-stream-stall"])
def test_stream_upstream_failure_mid_stream_ends_with_error_event(client, monkeypatch, model):
    # 状态码 200 已经发出去了，没法再改成 502；网关要在流里补一个错误事件，
    # 让客户端能分清"模型说完了"和"网关/上游出事了"，而不是看到一个静悄悄截断的流
    monkeypatch.setattr(settings, "upstream_timeout", 0.2)

    with client.stream("POST", "/v1/chat/completions", json=chat(model, stream=True)) as resp:
        assert resp.status_code == 200
        lines = [line for line in resp.iter_lines() if line]

    assert lines[0] == 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}'
    assert lines[-1].startswith("data: "), f"流的最后一行不是 SSE 事件：{lines[-1]!r}"
    assert "error" in json.loads(lines[-1].removeprefix("data: ")), f"流没有以错误事件结尾：{lines!r}"
