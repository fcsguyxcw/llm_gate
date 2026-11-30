"""Redis 连接和时钟。限流和额度的逻辑不在这里，在 ratelimit.py。"""

import time

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

client: redis.Redis | None = None


async def connect(url: str, timeout: float):
    global client
    # Redis 挂了时要快速失败（docs/decisions.md「Redis 挂了怎么办」）：
    # redis-py 默认 5 秒超时外加最多 10 次重试，实测 Redis 卡住时一次调用要 59.5 秒才报错
    client = redis.Redis.from_url(
        url,
        decode_responses=True,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
        retry=Retry(NoBackoff(), 0),
    )
    await client.ping()


async def close():
    await client.aclose()


def now() -> float:
    """限流用的当前时间（秒）。测试会替换掉它来固定时间，所以调用时要写 redis_conn.now()，
    不要 from redis_conn import now：那样拿到的是替换之前的函数。"""
    return time.time()
