"""测试基础设施本身：并发工具真的并发、Redis 连不上时真的快速失败。限流本身的测试由 Wesley 写。"""

import asyncio
import time

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from llm_gate import redis_conn
from tests.conftest import post_concurrently
from tests.test_forward import chat


def test_post_concurrently_overlaps_requests(client):
    # 假上游每个请求睡 0.3 秒：串行发 10 个要 3 秒，真并发应该在 1 秒内
    start = time.perf_counter()
    responses = post_concurrently(client, chat("fake-slow-ok"), 10)
    elapsed = time.perf_counter() - start

    assert [r.status_code for r in responses] == [200] * 10
    assert elapsed < 1.0, f"10 个请求用了 {elapsed:.2f} 秒，没有并发起来"


def test_redis_connect_fails_fast_when_nothing_listens(monkeypatch):
    # redis-py 默认会重试，实测连接被拒要 3.1 秒才报错；关掉重试后应该立刻报错
    monkeypatch.setattr(redis_conn, "client", redis_conn.client)  # 测完还原全局连接

    async def connect_to_closed_port():
        start = time.perf_counter()
        with pytest.raises(RedisConnectionError):
            await redis_conn.connect("redis://127.0.0.1:1/0", timeout=0.2)
        return time.perf_counter() - start

    elapsed = asyncio.run(connect_to_closed_port())
    assert elapsed < 0.5, f"连不上 Redis 用了 {elapsed:.2f} 秒才报错"
