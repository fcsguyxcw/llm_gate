"""故障处理：重试、换备用、熔断、超时预算，以及重试时一次请求只记一笔账、只预扣一次额度。规则见 docs/decisions.md 第 5 步。

路由用 route fixture 配：route("chat", "fake-500", "fake-ok") 表示逻辑名 chat 先试 fake-500 再试 fake-ok，
上游名就是模型名。假上游按模型名注入故障（tests/fake_upstream.py）。
"""

import json

import pytest

from llm_gate import upstream
from llm_gate.config import settings
from tests.conftest import sql
from tests.fake_upstream import calls
from tests.test_forward import chat
from tests.test_ratelimit import set_limits, tokens_left


def only_record():
    rows = sql("SELECT * FROM usage_records")
    assert len(rows) == 1, f"应该正好一行账，实际 {len(rows)} 行"
    return rows[0]


def post(client, model, **extra):
    return client.post("/v1/chat/completions", json=chat(model, **extra))


@pytest.fixture
def breaker_clock(monkeypatch):
    """固定熔断器看到的时间：breaker_clock.t += 30 让时间往前走 30 秒。"""
    class Clock:
        t = 1000.0
    monkeypatch.setattr(upstream, "monotonic", lambda: Clock.t)
    return Clock


def test_falls_back_to_next_upstream_and_bills_once(client, route):
    route("chat", "fake-500", "fake-ok")

    resp = post(client, "chat")

    assert resp.status_code == 200
    assert resp.json()["received_body"]["model"] == "fake-ok"  # 转发时 model 改写成了备用上游的模型名
    assert calls["fake-500"] == 2  # 主上游先试满 2 次才换
    r = only_record()
    assert (r["status"], r["billed_tokens"], r["model"]) == ("succeeded", 7, "chat")
    assert (r["served_model"], r["attempts"]) == ("fake-ok/fake-ok", 3)


def test_retries_reserve_quota_only_once(client, route, clock):
    # 试了 3 次，额度只扣实际用量 7：预扣一次（1026）、结算一次（退回 1019）
    set_limits(rpm=1000, tpm=10_000)
    route("chat", "fake-500", "fake-ok")

    assert post(client, "chat").status_code == 200

    assert tokens_left() == 10_000 - 7


def test_one_off_failure_is_absorbed_by_retrying_same_upstream(client, route):
    route("chat", "fake-500-once", "fake-ok")

    assert post(client, "chat").status_code == 200

    r = only_record()
    assert (r["served_model"], r["attempts"]) == ("fake-500-once/fake-500-once", 2)
    assert calls["fake-ok"] == 0


def test_upstream_429_switches_without_retrying(client, route):
    route("chat", "fake-429", "fake-ok")

    assert post(client, "chat").status_code == 200

    assert calls["fake-429"] == 1
    assert only_record()["attempts"] == 2


def test_client_error_is_returned_without_retry_or_fallback(client, route):
    route("chat", "fake-400", "fake-ok")

    resp = post(client, "chat")

    assert resp.status_code == 400
    assert calls["fake-400"] == 1 and calls["fake-ok"] == 0
    r = only_record()
    assert (r["status"], r["billed_tokens"], r["served_model"], r["attempts"]) == ("failed", 0, None, 1)


def test_upstream_401_switches_and_opens_circuit_at_once(client, route):
    route("chat", "fake-401", "fake-ok")

    assert post(client, "chat").status_code == 200
    assert post(client, "chat").status_code == 200

    # 第一个请求撞到 401 立刻熔断，第二个请求直接跳过它
    assert calls["fake-401"] == 1
    assert calls["fake-ok"] == 2


def test_circuit_opens_after_5_failures_and_probes_after_30s(client, route, breaker_clock):
    route("chat", "fake-500", "fake-ok")

    for _ in range(3):
        assert post(client, "chat").status_code == 200
    # 2 + 2 + 1 次：第 5 次连续失败时熔断打开，第三个请求就不再试第 2 次
    assert calls["fake-500"] == 5

    post(client, "chat")
    assert calls["fake-500"] == 5  # 打开期间直接跳过

    breaker_clock.t += 29
    post(client, "chat")
    assert calls["fake-500"] == 5  # 还不到 30 秒

    breaker_clock.t += 1
    post(client, "chat")
    assert calls["fake-500"] == 6  # 满 30 秒：放一个试探请求，失败后重新打开，不再试第 2 次

    post(client, "chat")
    assert calls["fake-500"] == 6


def test_half_open_lets_one_probe_through_and_success_closes(breaker_clock):
    b = upstream.Breaker()
    b.fail(open_now=True)
    breaker_clock.t += 30

    assert b.allow() is True  # 这个是试探请求
    assert b.allow() is False  # 试探结果出来之前，别的请求都跳过
    b.succeed()
    assert b.allow() is True and b.allow() is True  # 关闭了，正常放行


def test_probe_without_result_releases_the_slot(breaker_clock):
    # 试探请求撞上客户端参数错误或者被取消：既不算成功也不算失败，但名额要交还，否则熔断永远卡在半开
    b = upstream.Breaker()
    b.fail(open_now=True)
    breaker_clock.t += 30
    assert b.allow() is True
    b.release()
    assert b.allow() is True


def test_all_circuits_open_returns_503_with_retry_after(client, route, breaker_clock):
    route("chat", "fake-401")
    assert post(client, "chat").status_code == 500  # 上游 key 有问题是网关自己的错

    breaker_clock.t += 12
    resp = post(client, "chat")

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "18"
    assert calls["fake-401"] == 1
    assert sql("SELECT attempts FROM usage_records ORDER BY created_at")[1]["attempts"] == 0


def test_total_budget_stops_new_attempts(client, route, monkeypatch):
    # 每次尝试 0.2 秒读超时；第 1 次结束时 0.2 秒 < 0.3，还能开第 2 次；第 2 次结束时 0.4 秒，预算用完，不再换备用
    monkeypatch.setattr(settings, "read_timeout", 0.2)
    monkeypatch.setattr(settings, "total_budget", 0.3)
    route("chat", "fake-timeout", "fake-ok")

    resp = post(client, "chat")

    assert resp.status_code == 502
    assert calls["fake-ok"] == 0
    assert only_record()["attempts"] == 2


def test_stream_falls_back_when_upstream_dies_before_first_chunk(client, route):
    route("chat", "fake-stream-empty", "fake-ok")

    with client.stream("POST", "/v1/chat/completions", json=chat("chat", stream=True)) as resp:
        assert resp.status_code == 200
        lines = [line for line in resp.iter_lines() if line]

    assert lines[-1] == "data: [DONE]"
    assert len(lines) == 3  # 客户端只看到备用上游的完整流，没有重复的开头
    r = only_record()
    assert (r["status"], r["served_model"], r["attempts"]) == ("succeeded", "fake-ok/fake-ok", 3)


# 第一块之后流坏掉的几种样子：连接断开；连接正常关闭但没有 [DONE]；发来一行不是 JSON、或不是 JSON 对象的数据
@pytest.mark.parametrize("model", ["fake-stream-break", "fake-stream-no-done", "fake-stream-bad-json",
                                   "fake-stream-not-object"])
def test_stream_broken_after_first_chunk_fails_without_retry(client, route, clock, model):
    set_limits(rpm=1000, tpm=1000)
    route("chat", model, "fake-ok")

    with client.stream("POST", "/v1/chat/completions", json=chat("chat", stream=True, max_tokens=50)) as resp:
        lines = [line for line in resp.iter_lines() if line]

    # 第一块已经发给客户端了：只能在流里补错误事件，不能再换备用
    assert lines[0] == 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}'
    assert len(lines) == 2, f"客户端只该收到第一块和错误事件，坏掉的那行和之后的 [DONE] 不转发：{lines!r}"
    assert "error" in json.loads(lines[-1].removeprefix("data: ")), f"流没有以错误事件结尾：{lines!r}"
    assert calls["fake-ok"] == 0
    r = only_record()
    assert (r["status"], r["billed_tokens"], r["attempts"]) == ("failed", 0, 1)
    assert tokens_left() == 1000  # 预扣的额度全部退回


def test_unknown_model_is_rejected_before_billing(client):
    resp = post(client, "no-such-model")

    assert resp.status_code == 400
    assert resp.json()["error"]["message"] == "unknown model: no-such-model"
    assert sql("SELECT 1 FROM usage_records") == []
