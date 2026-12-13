"""和上游打交道：按路由的顺序尝试上游，失败时重试或换备用，每个上游一个熔断器。规则见 docs/decisions.md 第 5 步。

这里只负责拿到一个能用的上游响应：非流式要拿到完整的响应体，流式要拿到第一块数据。
记账和额度不归这里管：调用方在循环外面预扣一次、结算一次，所以重试多少次都只记一笔账。
"""

import asyncio
import logging
import math
import random
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass
from time import monotonic

import httpx
from fastapi.responses import JSONResponse, Response

from llm_gate.config import Upstream, settings

logger = logging.getLogger("llm_gate")

ATTEMPTS_PER_UPSTREAM = 2  # 每个上游最多试几次（docs/decisions.md「重试次数和间隔」）
FAILURES_TO_OPEN = 5  # 连续失败几次打开熔断（docs/decisions.md「熔断的打开和恢复」）
OPEN_SECONDS = 30  # 熔断打开多久以后放一个试探请求


# 所有客户端共用一个 SSL 上下文。每次新建 AsyncClient 时默认都会新建一个、重新加载 CA 证书，要 8ms CPU，
# 压测里网关因此在约 90 个请求/秒时 CPU 跑满，内存涨到 1GB 以上；共用之后新建一个客户端只要 0.08ms。
# 不共用一个客户端（连接池）：httpcore 的连接池每次请求都要扫一遍所有连接，几百并发时比这还慢（bench/README.md）
SSL_CONTEXT = httpx.create_ssl_context()


def error_response(message: str, code: int) -> JSONResponse:
    return JSONResponse({"error": {"message": message, "type": "gateway_error"}}, code)


class Breaker:
    """一个上游的熔断器，有三种状态：
    关闭（opened_at 为 None）：正常放行；
    打开（打开还不到 OPEN_SECONDS 秒）：直接跳过这个上游；
    半开（打开满 OPEN_SECONDS 秒）：只放一个试探请求，成功就关闭，失败就重新打开。"""

    def __init__(self):
        self.failures = 0  # 连续失败次数
        self.opened_at: float | None = None
        self.probing = False  # 半开时，试探请求是不是已经发出去了

    def allow(self) -> bool:
        if self.opened_at is None:
            return True
        if self.probing or monotonic() - self.opened_at < OPEN_SECONDS:
            return False
        self.probing = True  # 这个请求就是试探请求，结果出来之前别的请求都跳过
        return True

    def succeed(self):
        self.failures = 0
        self.opened_at = None
        self.probing = False

    def fail(self, open_now: bool = False):
        self.failures += 1
        self.probing = False
        # 半开时（opened_at 不是 None）试探失败，重新打开，从现在起再等 OPEN_SECONDS 秒
        if open_now or self.failures >= FAILURES_TO_OPEN or self.opened_at is not None:
            self.opened_at = monotonic()

    def release(self):
        """这次尝试不算成功也不算失败（客户端参数错误，或者请求被取消）：只把试探名额交还回去。"""
        self.probing = False

    def seconds_until_probe(self) -> float:
        return max(0.0, self.opened_at + OPEN_SECONDS - monotonic())


# 上游名 → 熔断器。存在进程内存里（docs/decisions.md「熔断状态存在哪里」）
breakers: defaultdict[str, Breaker] = defaultdict(Breaker)

# 一次失败的尝试属于哪一类（docs/decisions.md「哪些失败可以重试」「上游返回 401/402」）
RETRY = "retry"  # 连接失败、超时、5xx、第一块之前断开：在同一个上游再试
SWITCH = "switch"  # 上游 429：不在这个上游重试，直接换下一个
AUTH = "auth"  # 401/402：网关在这家的 key 或余额有问题，换下一个，并立刻熔断这家
CLIENT = "client"  # 其他 4xx：客户端参数错误，换谁都一样，原样返回


class AttemptFailed(Exception):
    def __init__(self, kind: str, response: Response, reason: str):
        super().__init__(reason)
        self.kind = kind
        self.response = response  # 如果这是最后一次尝试，就把它返回给客户端


@dataclass
class Opened:
    """拿到了能用的上游响应。流式请求的 client 和 response 由调用方在流结束时关闭。"""
    upstream: Upstream
    response: httpx.Response
    client: httpx.AsyncClient
    lines: AsyncIterator[str] | None  # 流式：从第一块开始的所有行
    content: bytes | None  # 非流式：完整响应体
    attempts: int = 0


@dataclass
class Failed:
    response: Response  # 返回给客户端的错误
    attempts: int


def classify(status: int) -> tuple[str, int]:
    """上游的非 200 状态码 → （失败类别，返回给客户端的状态码）。状态码映射沿用 docs/decisions.md「状态码返回」。"""
    if status in (401, 402):
        return AUTH, 500
    if status == 429:
        return SWITCH, 502  # 是上游在限网关的流，不是客户端超了自己的额度，所以不透传 429
    if status >= 500:
        return RETRY, 502
    return CLIENT, status


async def prepend(first: str, rest: AsyncIterator[str]) -> AsyncIterator[str]:
    """把已经读出来的第一行放回最前面，调用方看到的还是完整的流。"""
    yield first
    async for line in rest:
        yield line


async def try_once(up: Upstream, data: dict, stream: bool) -> Opened:
    """向一个上游发一次请求。成功返回 Opened，失败抛 AttemptFailed，失败时连接都已关闭。"""
    client = httpx.AsyncClient(verify=SSL_CONTEXT, timeout=httpx.Timeout(settings.read_timeout, connect=settings.connect_timeout))
    try:
        request = client.build_request(
            "POST", f"{up.base_url}/chat/completions",
            headers={"Authorization": f"Bearer {up.api_key}"},
            json={**data, "model": up.model},
        )
        # 两种请求都按流式接收，才能在读到第一块时就停下来判断；非流式紧接着读完整个响应体
        response = await client.send(request, stream=True)
        if response.status_code != 200:
            content = await response.aread()
            kind, code = classify(response.status_code)
            raise AttemptFailed(kind, Response(content, code, media_type=response.headers.get("content-type")),
                                f"status {response.status_code}")
        if not stream:
            content = await response.aread()  # 读超时也可能发生在这里，同样算可重试的失败
            await client.aclose()
            return Opened(up, response, client, None, content)
        # 流式：等到第一块数据才算成功。在这之前出错都还能重试，因为客户端什么都没收到
        # （docs/decisions.md「流式请求的重试边界」）
        lines = response.aiter_lines()
        try:
            first = await anext(lines)
        except StopAsyncIteration:
            raise AttemptFailed(RETRY, error_response("upstream closed the stream before sending data", 502),
                                "empty stream") from None
        return Opened(up, response, client, prepend(first, lines), None)
    except httpx.RequestError as e:
        await client.aclose()
        message = f"upstream request failed: {type(e).__name__} {e}"
        raise AttemptFailed(RETRY, error_response(message, 502), message) from e
    except BaseException:
        # 包括上面抛出的 AttemptFailed 和请求被取消：关掉连接再往外抛
        await client.aclose()
        raise


async def open_upstream(route: list[Upstream], data: dict, stream: bool) -> Opened | Failed:
    """按路由顺序尝试，每个上游最多 ATTEMPTS_PER_UPSTREAM 次，总耗时受 total_budget 限制。"""
    deadline = monotonic() + settings.total_budget
    attempts = 0
    last_failure: Response | None = None

    for up in route:
        breaker = breakers[up.name]
        for i in range(ATTEMPTS_PER_UPSTREAM):
            if i > 0:
                # 带随机抖动的等待：避免大量请求在同一时刻重试，一起压垮刚恢复的上游
                await asyncio.sleep(settings.retry_backoff * random.uniform(0.5, 1.5))
            if monotonic() >= deadline:
                logger.warning("upstream budget exhausted after %d attempts", attempts)
                return Failed(last_failure, attempts)
            if not breaker.allow():
                break  # 熔断打开：跳过这个上游，不占重试次数
            attempts += 1
            try:
                opened = await try_once(up, data, stream)
            except AttemptFailed as e:
                last_failure = e.response
                if e.kind == CLIENT:
                    breaker.release()
                    return Failed(e.response, attempts)
                breaker.fail(open_now=(e.kind == AUTH))
                if e.kind == AUTH:
                    logger.error("upstream %s rejected the gateway's key (%s), circuit opened", up.name, e)
                    break
                logger.warning("upstream %s attempt %d failed: %s", up.name, i + 1, e)
                if e.kind == SWITCH:
                    break
                continue
            except BaseException:
                breaker.release()  # 被取消了：没有结果，交还试探名额
                raise
            breaker.succeed()
            opened.attempts = attempts
            return opened

    if attempts == 0:
        # 一次都没发出去：所有上游都在熔断。告诉客户端最早什么时候会有上游开始试探
        wait = min(breakers[up.name].seconds_until_probe() for up in route)
        resp = error_response("all upstreams are unavailable", 503)
        resp.headers["Retry-After"] = str(max(1, math.ceil(wait)))
        return Failed(resp, 0)
    return Failed(last_failure, attempts)
