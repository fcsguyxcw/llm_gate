"""鉴权和记账：每个请求一行账，结算规则见 docs/decisions.md。"""

import json

from llm_gate.main import settings
from tests.conftest import sql
from tests.test_forward import chat


def only_record():
    rows = sql("SELECT * FROM usage_records")
    assert len(rows) == 1, f"应该正好一行账，实际 {len(rows)} 行"
    return rows[0]


def stream_lines(client, body):
    with client.stream("POST", "/v1/chat/completions", json=body) as resp:
        assert resp.status_code == 200
        return [line for line in resp.iter_lines() if line]


def test_missing_or_invalid_gateway_key_is_rejected(client):
    del client.headers["Authorization"]
    assert client.post("/v1/chat/completions", json=chat("fake-ok")).status_code == 401

    client.headers["Authorization"] = "Bearer sk-gate-wrong"
    resp = client.post("/v1/chat/completions", json=chat("fake-ok"))
    assert resp.status_code == 401
    assert resp.json()["error"]["type"] == "gateway_error"

    assert sql("SELECT * FROM usage_records") == []


def test_key_is_stored_as_hash_only(client):
    key = client.headers["Authorization"].removeprefix("Bearer ")
    stored = sql("SELECT key_hash FROM api_keys")[0]["key_hash"]
    assert key not in stored


def test_non_stream_success_bills_actual_usage(client):
    client.post("/v1/chat/completions", json=chat("fake-ok"))

    r = only_record()
    assert r["status"] == "succeeded"
    assert r["estimated_tokens"] == len("hi") + 1024  # 没给 max_tokens，按默认值估
    assert (r["prompt_tokens"], r["completion_tokens"], r["billed_tokens"]) == (5, 2, 7)
    assert r["finished_at"] is not None


def test_upstream_error_is_not_billed(client):
    client.post("/v1/chat/completions", json=chat("fake-500"))

    r = only_record()
    assert (r["status"], r["billed_tokens"]) == ("failed", 0)


def test_stream_bills_usage_and_hides_usage_chunk_client_did_not_ask_for(client):
    lines = stream_lines(client, chat("fake-ok", stream=True))

    # 假上游只在收到 include_usage 时才发 usage 块，账上有 usage 说明网关加上了这个参数；
    # 客户端没要过，那一块就不应该转给它
    assert not any('"usage"' in line for line in lines)
    r = only_record()
    assert (r["status"], r["billed_tokens"]) == ("succeeded", 7)


def test_stream_forwards_usage_chunk_when_client_asked(client):
    lines = stream_lines(client, chat("fake-ok", stream=True, stream_options={"include_usage": True}))

    usage_chunks = [json.loads(line.removeprefix("data: ")) for line in lines if '"usage"' in line]
    assert usage_chunks == [{"choices": [], "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}}]
    assert only_record()["billed_tokens"] == 7


def test_stream_keeps_content_chunk_that_carries_usage(client):
    # DeepSeek 把 usage 挂在最后一个内容块上：这一块有内容，必须照常转发
    lines = stream_lines(client, chat("fake-stream-deepseek", stream=True))

    assert len(lines) == 3
    assert only_record()["billed_tokens"] == 7


def test_client_disconnect_bills_estimate(client):
    with client.stream("POST", "/v1/chat/completions",
                       json=chat("fake-stream-slow", stream=True, max_tokens=50)) as resp:
        for line in resp.iter_lines():
            if line:
                break

    r = only_record()
    assert (r["status"], r["billed_tokens"]) == ("cancelled", len("hi") + 50)


def test_upstream_crash_mid_stream_is_not_billed(client):
    stream_lines(client, chat("fake-stream-break", stream=True))

    r = only_record()
    assert (r["status"], r["billed_tokens"], r["prompt_tokens"]) == ("failed", 0, None)


def test_upstream_unreachable_is_not_billed(client, monkeypatch):
    monkeypatch.setattr(settings, "upstream_base_url", "http://127.0.0.1:1")
    client.post("/v1/chat/completions", json=chat("fake-ok", stream=True))

    assert (only_record()["status"], only_record()["billed_tokens"]) == ("failed", 0)
