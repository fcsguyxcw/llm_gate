import os
import socket
import threading
import time

import pytest
import uvicorn

# 必须在 import 网关之前设好：Settings 在 import 时就读取环境变量。
# 环境变量优先于 .env，所以测试永远不会用到真实 key。
os.environ["UPSTREAM_API_KEY"] = "test-key"

# 测试只连本机的假上游，不能经过机器上的代理：否则代理会替不存在的上游
# 返回它自己的 502，测试结果取决于跑测试的终端有没有设 NO_PROXY。
# 不能只删 *_PROXY：环境变量里没有代理时，macOS 上会改读系统代理设置。
os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1,localhost"

from fastapi.testclient import TestClient  # noqa: E402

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


@pytest.fixture
def client(fake_upstream_url, monkeypatch):
    """网关的测试客户端，上游指向假上游。"""
    monkeypatch.setattr(settings, "upstream_base_url", fake_upstream_url)
    return TestClient(app)
