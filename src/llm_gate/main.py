import asyncio
import json
import logging
import uuid
from contextlib import aclosing, asynccontextmanager

import anyio
import httpx
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, ConfigDict
from pydantic_settings import BaseSettings, SettingsConfigDict
from redis.exceptions import RedisError

from llm_gate import db, ratelimit, redis_conn

logger = logging.getLogger("llm_gate")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    upstream_base_url: str = "https://api.deepseek.com"
    upstream_api_key: str
    upstream_timeout: float = 60.0
    database_url: str = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate"
    redis_url: str = "redis://127.0.0.1:6379/0"
    # Redis 的连接和读写超时（秒）。Redis 挂了时拒绝请求，所以要快速失败（docs/decisions.md）
    redis_timeout: float = 0.2
    # api_keys 里 rpm_limit / tpm_limit 为 NULL 的 key 用这两个默认额度
    default_rpm_limit: int = 60
    default_tpm_limit: int = 100_000


settings = Settings()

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


def error_response(message:str, code:int):
    return JSONResponse({"error":{"message":message,"type":"gateway_error"}}, code)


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

    data=request.model_dump(exclude_none=True)
    headers={"Authorization":f"Bearer {settings.upstream_api_key}"}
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

    async def finish(status: str, billed: int, prompt_tokens: int | None = None, completion_tokens: int | None = None):
        """每种结局都经过这里，而且只经过一次：先写账本，再结算额度（docs/decisions.md「TPM 预扣与结算」）。"""
        await db.settle(record_id, status, billed, prompt_tokens, completion_tokens)
        await settle_quota(billed)

    if request.stream:
        # 不管客户端传没传，都让上游在流的最后报 usage；记下客户端自己要没要，决定纯 usage 块转不转
        client_options = data.get("stream_options") or {}
        client_wants_usage = bool(client_options.get("include_usage"))
        data["stream_options"] = {**client_options, "include_usage": True}

        try:
            client=httpx.AsyncClient(timeout=settings.upstream_timeout)
            url=f"{settings.upstream_base_url}/chat/completions"
            req=client.build_request("POST", url, headers=headers, json=data)
            response= await client.send(req,stream=True)
            if(response.status_code!=200):
                code=response.status_code
                if response.status_code==401 or response.status_code==402:
                    code=500
                if response.status_code<=599 and response.status_code>=500:
                    code=502
                s=await response.aread()
                await response.aclose()
                await client.aclose()
                await finish("failed", 0)
                return Response(s, code, media_type=response.headers.get("content-type"))

            async def generator():
                usage = None
                try:
                    # 按行读才能看懂每个 SSE 事件，从里面找 usage
                    async for line in response.aiter_lines():
                        if line.startswith("data: ") and line != "data: [DONE]":
                            chunk = json.loads(line.removeprefix("data: "))
                            if chunk.get("usage"):
                                usage = chunk["usage"]
                                # OpenAI 会单独发一个 choices 为空的 usage 块，客户端没要过就不转；
                                # DeepSeek 把 usage 挂在最后一个内容块上，内容块照常转
                                if not chunk.get("choices") and not client_wants_usage:
                                    continue
                        yield line + "\n"
                except httpx.RequestError as e:
                    # 上游中途崩了：不收钱
                    await finish("failed", 0)
                    # 200 已经发出去了，改不了状态码；在流里补一个错误事件，让客户端知道流是断掉的，不是说完了
                    s=json.dumps({"error":{"message":f"upstream failed mid-stream: {type(e).__name__} {e}","type":"gateway_error"}})
                    yield f"data: {s}\n\n"
                except (asyncio.CancelledError, GeneratorExit):
                    # 客户端中途断开：按预估值收。当前任务已经被取消，不屏蔽的话这里的 await 会被立刻再次取消
                    with anyio.CancelScope(shield=True):
                        await finish("cancelled", estimated)
                    raise
                else:
                    await settle_finished(finish, record_id, usage, estimated)
                finally:
                    await response.aclose()
                    await client.aclose()
            return ClosingStreamingResponse(generator(),media_type="text/event-stream")

        except httpx.RequestError as e:
            await client.aclose()
            await finish("failed", 0)
            return error_response(f"upstream request failed: {type(e).__name__} {e}", 502)

    try:
        async with httpx.AsyncClient(timeout=settings.upstream_timeout) as client:
            response=await client.post(
                url=f"{settings.upstream_base_url}/chat/completions",
                headers=headers,
                json=data
            )
            code=response.status_code
            if(code>=500 and code<=600):
                code=502
            if(code==401 or code==402):
                code=500
    except httpx.RequestError as e:
        # 超时、连接失败等都是上游的问题，按 docs/decisions.md 返回 502
        await finish("failed", 0)
        return error_response(f"upstream request failed: {type(e).__name__} {e}", 502)

    if response.status_code == 200:
        try:
            usage = response.json().get("usage")
        except ValueError:
            usage = None
        await settle_finished(finish, record_id, usage, estimated)
    else:
        await finish("failed", 0)

    # 原样返回上游的响应体：上游返回的不是 JSON 时也不会出错
    return Response(response.content, code, media_type=response.headers.get("content-type"))
