import asyncio
import json
import logging
import uuid
from contextlib import aclosing, asynccontextmanager

import anyio
import httpx
from fastapi import FastAPI, Header
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel, ConfigDict
from redis.exceptions import RedisError

from llm_gate import db, ratelimit, redis_conn
from llm_gate.config import settings
from llm_gate.upstream import Failed, error_response, open_upstream

logger = logging.getLogger("llm_gate")

# 客户端没传 max_tokens 时，按这么多 completion token 预估
DEFAULT_COMPLETION_ESTIMATE = 1024


@asynccontextmanager
async def lifespan(app):
    await db.connect(settings.database_url)
    await redis_conn.connect(settings.redis_url, settings.redis_timeout)
    yield
    await redis_conn.close()
    await db.close()


app=FastAPI(lifespan=lifespan)

class Request_client(BaseModel):
    # extra="allow"：tools、max_tokens 等没在这里列出的字段也收下，原样转给上游
    model_config = ConfigDict(extra="allow")

    model:str
    messages:list[dict]
    temperature:float|None=None
    stream:bool=False


class ClosingStreamingResponse(StreamingResponse):
    """StreamingResponse 在发送时被取消（客户端断开），只会丢下 generator，不会关闭它：
    generator 里的 except/finally 要等垃圾回收才执行，上游连接和记账都跟着悬着。
    这里保证不管怎么结束，generator 都会被立刻关闭。"""

    async def stream_response(self, send):
        async with aclosing(self.body_iterator):
            await super().stream_response(send)


class BrokenStream(Exception):
    """上游的流在第一块之后坏掉了，但不是连接错误：缺了 [DONE]，或者发来的数据不是 JSON 对象。"""


def estimate_tokens(data: dict) -> int:
    # 粗略的上限：一个字符最多算一个 token（中文大约如此，英文会估多），
    # completion 按客户端给的 max_tokens，没给就用默认值
    prompt = sum(len(str(m.get("content", ""))) for m in data["messages"])
    completion = data.get("max_tokens") or data.get("max_completion_tokens") or DEFAULT_COMPLETION_ESTIMATE
    return prompt + completion


async def settle_finished(finish, record_id, usage: dict | None, estimated: int):
    """上游正常结束时结算：有 usage 按实际值，多退少补。"""
    if usage is None:
        # 上游正常结束却没给 usage，说明上游不支持或者配置错了；先按预估值收，并大声报出来
        logger.error("upstream finished without usage, billing estimate: record=%s", record_id)
        await finish("succeeded", estimated)
        return
    await finish("succeeded", usage["prompt_tokens"] + usage["completion_tokens"],
                 usage["prompt_tokens"], usage["completion_tokens"])


@app.post("/v1/chat/completions")
async def process_request(request:Request_client, authorization:str|None=Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        return error_response("missing gateway api key", 401)
    key = await db.find_key(authorization.removeprefix("Bearer "))
    if key is None:
        return error_response("invalid gateway api key", 401)
    api_key_id = key["id"]
    # 这个 key 的额度：表里是 NULL 就用默认值。不能用 or：那样 0 会被悄悄换成默认值，而 0 应该让 ratelimit 报错
    rpm_limit = key["rpm_limit"] if key["rpm_limit"] is not None else settings.default_rpm_limit
    tpm_limit = key["tpm_limit"] if key["tpm_limit"] is not None else settings.default_tpm_limit
    route = settings.routes.get(request.model)
    if route is None:
        return error_response(f"unknown model: {request.model}", 400)

    data=request.model_dump(exclude_none=True)
    client_wants_usage = False
    if request.stream:
        # 不管客户端传没传，都让上游在流的最后报 usage；记下客户端自己要没要，决定纯 usage 块转不转
        client_options = data.get("stream_options") or {}
        client_wants_usage = bool(client_options.get("include_usage"))
        data["stream_options"] = {**client_options, "include_usage": True}
    estimated = estimate_tokens(data)
    # id 在这里生成，而不是由 insert_pending 生成：限流预扣在写账本之前，要用同一个 id（docs/decisions.md「限流检查的位置」）
    record_id = uuid.uuid4()

    # 限流检查在写账本之前：被拒的请求不记账（docs/decisions.md「限流检查的位置」）
    try:
        reservation = await ratelimit.reserve(api_key_id, rpm_limit, tpm_limit, estimated)
    except RedisError as e:
        # Redis 挂了就拒绝请求（docs/decisions.md「Redis 挂了怎么办」）
        logger.error("rate limiter unavailable, rejecting request: %s: %s", type(e).__name__, e)
        return error_response("rate limiter unavailable", 500)
    if not reservation.allowed:
        resp = error_response(f"rate limit exceeded: {' and '.join(reservation.exceeded)}", 429)
        resp.headers["Retry-After"] = str(reservation.retry_after)
        return resp

    async def settle_quota(billed: int):
        try:
            await ratelimit.settle(api_key_id, tpm_limit, reservation.cost, billed)
        except RedisError as e:
            # 请求已经服务完，拒绝不了了；预扣的令牌没退回，额度暂时偏紧，令牌桶会自己补回来
            logger.error("quota settle failed, reserved tokens not returned: record=%s %s: %s",
                         record_id, type(e).__name__, e)

    try:
        await db.insert_pending(record_id, api_key_id, request.model, request.stream, estimated)
    except Exception:
        # 账本写不进去，请求不会转发，把预扣全部退回去再抛出
        await settle_quota(0)
        raise

    # 重试和换备用全在 open_upstream 里面；预扣和写账本都在它外面，所以试多少次都只扣一次、记一笔
    result = await open_upstream(route, data, request.stream)
    served_model = None if isinstance(result, Failed) else f"{result.upstream.name}/{result.upstream.model}"

    async def finish(status: str, billed: int, prompt_tokens: int | None = None, completion_tokens: int | None = None):
        """每种结局都经过这里，而且只经过一次：先写账本，再结算额度（docs/decisions.md「TPM 预扣与结算」）。"""
        await db.settle(record_id, status, billed, prompt_tokens, completion_tokens, served_model, result.attempts)
        await settle_quota(billed)

    if isinstance(result, Failed):
        await finish("failed", 0)
        return result.response

    response = result.response
    if not request.stream:
        try:
            usage = response.json().get("usage")
        except ValueError:
            usage = None
        await settle_finished(finish, record_id, usage, estimated)
        # 原样返回上游的响应体：上游返回的不是 JSON 时也不会出错
        return Response(result.content, 200, media_type=response.headers.get("content-type"))

    async def generator():
        usage = None
        done = False
        try:
            # 按行读才能看懂每个 SSE 事件，从里面找 usage；第一行 open_upstream 已经读到了，放在最前面
            async for line in result.lines:
                if line == "data: [DONE]":
                    done = True
                elif line.startswith("data: "):
                    try:
                        chunk = json.loads(line.removeprefix("data: "))
                    except json.JSONDecodeError as e:
                        raise BrokenStream(f"upstream sent invalid JSON: {e}") from e
                    if not isinstance(chunk, dict):
                        raise BrokenStream(f"upstream sent JSON that is not an object: {line}")
                    if chunk.get("usage"):
                        usage = chunk["usage"]
                        # OpenAI 会单独发一个 choices 为空的 usage 块，客户端没要过就不转；
                        # DeepSeek 把 usage 挂在最后一个内容块上，内容块照常转
                        if not chunk.get("choices") and not client_wants_usage:
                            continue
                yield line + "\n"
            if not done:
                # 连接正常关闭但没收到 [DONE]：上游没说完，和中途断开一样处理
                raise BrokenStream("upstream closed the stream without [DONE]")
        except (httpx.RequestError, BrokenStream) as e:
            # 上游中途崩了：不收钱。第一块已经发给客户端了，不能再重试
            await finish("failed", 0)
            # 200 已经发出去了，改不了状态码；在流里补一个错误事件，让客户端知道流是断掉的，不是说完了
            s=json.dumps({"error":{"message":f"upstream failed mid-stream: {type(e).__name__} {e}","type":"gateway_error"}})
            # 开头多一个换行：上游可能断在 data: 行和它后面的空行之间，不隔开的话错误事件会和上一条粘成一个事件
            yield f"\ndata: {s}\n\n"
        except (asyncio.CancelledError, GeneratorExit):
            # 客户端中途断开：按预估值收。当前任务已经被取消，不屏蔽的话这里的 await 会被立刻再次取消
            with anyio.CancelScope(shield=True):
                await finish("cancelled", estimated)
            raise
        else:
            await settle_finished(finish, record_id, usage, estimated)
        finally:
            await response.aclose()
            await result.client.aclose()
    return ClosingStreamingResponse(generator(),media_type="text/event-stream")
