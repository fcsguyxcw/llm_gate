"""限流和额度：并发下不超发、429 和 Retry-After、预扣多退少补、Redis 挂了拒绝请求。规则见 docs/decisions.md。

时间都用 clock fixture 固定住：测试不会碰巧跨过窗口边界，令牌桶也不会在测试期间补令牌，
所以放行数和剩余令牌都能断言成精确相等。
"""

import time

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from llm_gate import ratelimit, redis_conn
from tests.conftest import post_concurrently, redis_cmd, sql
from tests.test_forward import chat

KEY_ID = 1  # client fixture 每个测试只建一个 key，表的 id 从 1 开始


def set_limits(rpm, tpm):
    sql("UPDATE api_keys SET rpm_limit = $1, tpm_limit = $2", rpm, tpm)


def tokens_left():
    return float(redis_cmd("HGET", ratelimit.tpm_key(KEY_ID), "tokens"))


def wait_until_settled():
    # 断开连接的那条路径在网关的后台事件循环里结算，测试线程可能先一步读到结果
    deadline = time.monotonic() + 2
    while sql("SELECT 1 FROM usage_records WHERE status = 'pending'"):
        assert time.monotonic() < deadline, "请求 2 秒内没有结算"
        time.sleep(0.01)


def count(responses, status):
    return [r.status_code for r in responses].count(status)


def test_rpm_never_overissues_under_concurrency(client, clock):
    set_limits(rpm=10, tpm=1_000_000)

    responses = post_concurrently(client, chat("fake-ok"), 50)

    assert (count(responses, 200), count(responses, 429)) == (10, 40)
    assert redis_cmd("GET", ratelimit.rpm_key(KEY_ID, clock.t)) == "10"
    # 被限流拒绝的请求不记账
    assert len(sql("SELECT 1 FROM usage_records")) == 10


def test_tpm_never_overissues_under_concurrency(client, clock):
    # 每个请求预估 len("hi") + 98 = 100，桶里 1000：正好放 10 个
    set_limits(rpm=1000, tpm=1000)
    body = chat("fake-slow-ok", max_tokens=98)  # 上游慢 0.3 秒，所有请求都在第一个结算之前完成预扣

    responses = post_concurrently(client, body, 30)

    assert (count(responses, 200), count(responses, 429)) == (10, 20)
    assert all("tpm" in r.json()["error"]["message"] for r in responses if r.status_code == 429)
    # 预扣 10 × 100，每个实际收 7，结算退回 10 × 93
    assert tokens_left() == 1000 - 10 * 100 + 10 * 93


def test_rejected_request_gets_429_with_retry_after(client, clock):
    set_limits(rpm=1, tpm=1_000_000)
    assert client.post("/v1/chat/completions", json=chat("fake-ok")).status_code == 200

    clock.t += 47
    resp = client.post("/v1/chat/completions", json=chat("fake-ok"))

    assert resp.status_code == 429
    assert resp.headers["Retry-After"] == "13"  # 窗口还剩 60 − 47 秒
    assert resp.json()["error"] == {"message": "rate limit exceeded: rpm", "type": "gateway_error"}


def test_rpm_allows_again_in_next_window(client, clock):
    set_limits(rpm=1, tpm=1_000_000)
    assert client.post("/v1/chat/completions", json=chat("fake-ok")).status_code == 200
    assert client.post("/v1/chat/completions", json=chat("fake-ok")).status_code == 429

    clock.t += 60

    assert client.post("/v1/chat/completions", json=chat("fake-ok")).status_code == 200


def test_both_limits_exceeded_waits_for_the_longer_one(client, clock):
    set_limits(rpm=1, tpm=100)
    body = chat("fake-ok", max_tokens=98)  # 预估 100
    assert client.post("/v1/chat/completions", json=body).status_code == 200  # 扣 100、退 93，剩 93

    resp = client.post("/v1/chat/completions", json=body)

    # RPM 要等窗口结束 60 秒；TPM 还差 7 个，每秒补 100/60 个，要 4.2 秒；取较大的
    assert resp.status_code == 429
    assert resp.headers["Retry-After"] == "60"
    assert resp.json()["error"]["message"] == "rate limit exceeded: rpm and tpm"


def test_upstream_failure_returns_whole_reservation(client, clock):
    set_limits(rpm=1000, tpm=1000)

    client.post("/v1/chat/completions", json=chat("fake-500", max_tokens=98))

    assert tokens_left() == 1000


def test_client_disconnect_keeps_estimate_charged(client, clock):
    set_limits(rpm=1000, tpm=1000)
    with client.stream("POST", "/v1/chat/completions",
                       json=chat("fake-stream-slow", stream=True, max_tokens=50)) as resp:
        for line in resp.iter_lines():
            if line:
                break
    wait_until_settled()

    # 断开时按预估值收费，所以额度也按预估值扣着，不退
    assert tokens_left() == 1000 - (len("hi") + 50)


def test_estimate_above_capacity_is_reserved_at_capacity(client, clock):
    set_limits(rpm=1000, tpm=1000)

    resp = client.post("/v1/chat/completions", json=chat("fake-ok", max_tokens=5000))

    # 预估 5002 超过容量，按 1000 预扣，所以能放行；实际只用了 7，退回 993
    assert resp.status_code == 200
    assert tokens_left() == 1000 - 7


def test_actual_usage_above_reservation_goes_into_debt(client, clock):
    set_limits(rpm=1000, tpm=5)  # 容量 5，预估 1026 按 5 预扣；实际收 7，再补扣 2

    assert client.post("/v1/chat/completions", json=chat("fake-ok")).status_code == 200

    assert tokens_left() == -2
    # 欠着账：下一个请求要等补回到 5 个，还差 7 个，每秒补 5/60 个，要 84 秒
    resp = client.post("/v1/chat/completions", json=chat("fake-ok"))
    assert (resp.status_code, resp.headers["Retry-After"]) == (429, "84")


def test_redis_down_rejects_request_with_500(client, monkeypatch):
    unreachable = redis.Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.2,
                                       retry=Retry(NoBackoff(), 0))
    monkeypatch.setattr(redis_conn, "client", unreachable)

    resp = client.post("/v1/chat/completions", json=chat("fake-ok"))

    assert resp.status_code == 500
    assert resp.json()["error"]["message"] == "rate limiter unavailable"
    assert sql("SELECT 1 FROM usage_records") == []
