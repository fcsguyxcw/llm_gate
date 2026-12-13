import asyncio
import os
import socket
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

import asyncpg
import pytest
import redis.asyncio as redis
import uvicorn

# 必须在 import 网关之前设好：Settings 在 import 时就读取环境变量。
# 环境变量优先于 .env，所以测试永远不会用到真实 key。
# 路由表在 client fixture 里按假上游的端口填，这里先给一个空的，让 Settings 能构造出来
os.environ["ROUTES"] = "{}"
# 测试用单独的库，和开发用的 llm_gate 库共用 docker-compose 起的那个 Postgres
ADMIN_DB_URL = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate"
TEST_DB_URL = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate_test"
os.environ["DATABASE_URL"] = TEST_DB_URL
# 测试用 Redis 的 15 号库，每个测试前清空；开发用的是 0 号库，不会被误删
TEST_REDIS_URL = "redis://127.0.0.1:6379/15"
os.environ["REDIS_URL"] = TEST_REDIS_URL

# 测试只连本机的假上游，不能经过机器上的代理：否则代理会替不存在的上游
# 返回它自己的 502，测试结果取决于跑测试的终端有没有设 NO_PROXY。
# 不能只删 *_PROXY：环境变量里没有代理时，macOS 上会改读系统代理设置。
os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1,localhost"

from fastapi.testclient import TestClient  # noqa: E402

from llm_gate import db, redis_conn, upstream  # noqa: E402
from llm_gate.config import Upstream, settings  # noqa: E402
from llm_gate.main import app  # noqa: E402
from tests.fake_upstream import MODELS, calls  # noqa: E402
from tests.fake_upstream import app as fake_app  # noqa: E402


@pytest.fixture(scope="session")
def fake_upstream_url():
    """在后台线程里把假上游跑成一个真的 HTTP 服务，网关的超时才会真实生效。"""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))  # 端口 0：让系统分配一个空闲端口
    port = sock.getsockname()[1]

    server = uvicorn.Server(uvicorn.Config(fake_app, log_level="warning"))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    deadline = time.monotonic() + 5
    while not server.started:
        if time.monotonic() > deadline:
            raise RuntimeError("假上游 5 秒内没有启动")
        time.sleep(0.01)

    yield f"http://127.0.0.1:{port}"

    server.should_exit = True
    thread.join()


def sql(query, *args):
    """在测试线程里直接查库。网关自己的连接池跑在 TestClient 的事件循环里，不能拿来用。"""
    async def run():
        conn = await asyncpg.connect(TEST_DB_URL)
        try:
            return await conn.fetch(query, *args)
        finally:
            await conn.close()
    return asyncio.run(run())


def redis_cmd(*args):
    """在测试线程里直接发一条 Redis 命令，比如 redis_cmd("GET", key)。理由同 sql()：网关的连接属于另一个事件循环。"""
    async def run():
        r = redis.Redis.from_url(TEST_REDIS_URL, decode_responses=True)
        try:
            return await r.execute_command(*args)
        finally:
            await r.aclose()
    return asyncio.run(run())


def post_concurrently(client, body, n):
    """同时发出 n 个请求，返回 n 个响应（顺序和完成先后无关，断言时只数状态码）。
    TestClient 在后台事件循环里跑网关，每个线程的请求都投递进去，在那里就是并发的协程。"""
    with ThreadPoolExecutor(max_workers=n) as pool:
        return list(pool.map(lambda _: client.post("/v1/chat/completions", json=body), range(n)))


class Clock:
    def __init__(self, t: float):
        self.t = t

    def now(self) -> float:
        return self.t


@pytest.fixture
def clock(monkeypatch):
    """固定限流看到的时间：clock.t = 59.0 设定当前时刻，clock.t += 1 往前走。
    默认停在整分钟的开头，测试不会碰巧跨过窗口边界，令牌桶也不会在测试期间偷偷补令牌。"""
    c = Clock(1_800_000_000.0)  # 能被 60 整除
    monkeypatch.setattr(redis_conn, "now", c.now)
    return c


@pytest.fixture(scope="session")
def test_redis():
    try:
        redis_cmd("PING")
    except OSError as e:
        raise RuntimeError("连不上 Redis，先跑 docker compose up -d") from e


@pytest.fixture(scope="session")
def test_database():
    async def create():
        conn = await asyncpg.connect(ADMIN_DB_URL)
        try:
            if not await conn.fetchval("SELECT 1 FROM pg_database WHERE datname = 'llm_gate_test'"):
                await conn.execute("CREATE DATABASE llm_gate_test")
        finally:
            await conn.close()
    try:
        asyncio.run(create())
    except OSError as e:
        raise RuntimeError("连不上 Postgres，先跑 docker compose up -d") from e


@pytest.fixture
def client(fake_upstream_url, test_database, test_redis, monkeypatch):
    """网关的测试客户端：上游指向假上游，每个测试一张干净的账、一个空的 Redis 库和一个新的网关 key。
    key 的 rpm_limit / tpm_limit 是 NULL（用默认额度），要别的额度就 sql("UPDATE api_keys SET ...")。"""
    # 熔断器存在进程内存里，不清空的话上一个测试打开的熔断会带到下一个测试
    monkeypatch.setattr(upstream, "breakers", defaultdict(upstream.Breaker))
    # 重试之间不等：测试只关心试了几次，不关心等了多久
    monkeypatch.setattr(settings, "retry_backoff", 0)
    calls.clear()
    # 每个故障模型一条同名路由，只有一个上游，上游名也用模型名；要多个上游时用 route fixture
    monkeypatch.setattr(settings, "routes", {
        m: [Upstream(name=m, base_url=fake_upstream_url, api_key="test-key", model=m)] for m in MODELS
    })
    # with 会触发 lifespan：建连接池、建表、连 Redis
    with TestClient(app) as c:
        sql("TRUNCATE usage_records, api_keys RESTART IDENTITY")
        redis_cmd("FLUSHDB")
        key = db.new_key()
        sql("INSERT INTO api_keys (name, key_hash) VALUES ('test', $1)", db.hash_key(key))
        c.headers["Authorization"] = f"Bearer {key}"
        yield c


@pytest.fixture
def route(client, fake_upstream_url):
    """配一条路由：route("chat", "fake-500", "fake-ok") 让逻辑名 chat 先试 fake-500、再试 fake-ok。
    上游名就是模型名；base_url 默认是假上游，传 base_url="http://127.0.0.1:1" 模拟连不上。"""
    def set_route(name, *models, base_url=fake_upstream_url):
        settings.routes[name] = [Upstream(name=m, base_url=base_url, api_key="test-key", model=m) for m in models]
    return set_route
