import asyncio
import os
import socket
import threading
import time

import asyncpg
import pytest
import uvicorn

# 必须在 import 网关之前设好：Settings 在 import 时就读取环境变量。
# 环境变量优先于 .env，所以测试永远不会用到真实 key。
os.environ["UPSTREAM_API_KEY"] = "test-key"
# 测试用单独的库，和开发用的 llm_gate 库共用 docker-compose 起的那个 Postgres
ADMIN_DB_URL = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate"
TEST_DB_URL = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate_test"
os.environ["DATABASE_URL"] = TEST_DB_URL

# 测试只连本机的假上游，不能经过机器上的代理：否则代理会替不存在的上游
# 返回它自己的 502，测试结果取决于跑测试的终端有没有设 NO_PROXY。
# 不能只删 *_PROXY：环境变量里没有代理时，macOS 上会改读系统代理设置。
os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1,localhost"

from fastapi.testclient import TestClient  # noqa: E402

from llm_gate import db  # noqa: E402
from llm_gate.main import app, settings  # noqa: E402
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
def client(fake_upstream_url, test_database, monkeypatch):
    """网关的测试客户端：上游指向假上游，每个测试一张干净的账和一个新的网关 key。"""
    monkeypatch.setattr(settings, "upstream_base_url", fake_upstream_url)
    # with 会触发 lifespan：建连接池、建表
    with TestClient(app) as c:
        sql("TRUNCATE usage_records, api_keys RESTART IDENTITY")
        key = db.new_key()
        sql("INSERT INTO api_keys (name, key_hash) VALUES ('test', $1)", db.hash_key(key))
        c.headers["Authorization"] = f"Bearer {key}"
        yield c
