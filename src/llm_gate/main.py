import asyncio
import json
import logging
from contextlib import aclosing, asynccontextmanager

import anyio
import httpx
from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, ConfigDict
from pydantic_settings import BaseSettings, SettingsConfigDict

from llm_gate import db

logger = logging.getLogger("llm_gate")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    upstream_base_url: str = "https://api.deepseek.com"
    upstream_api_key: str
    upstream_timeout: float = 60.0
    database_url: str = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate"


settings = Settings()

# 客户端没传 max_tokens 时，按这么多 completion token 预估
DEFAULT_COMPLETION_ESTIMATE = 1024


@asynccontextmanager
async def lifespan(app):
    await db.connect(settings.database_url)
    yield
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


async def settle_finished(record_id, usage: dict | None, estimated: int):
    """上游正常结束时结算：有 usage 按实际值，多退少补。"""
    if usage is None:
        # 上游正常结束却没给 usage，说明上游不支持或者配置错了；先按预估值收，并大声报出来
        logger.error("upstream finished without usage, billing estimate: record=%s", record_id)
        await db.settle(record_id, "succeeded", estimated)
        return
    await db.settle(record_id, "succeeded", usage["prompt_tokens"] + usage["completion_tokens"],
                    usage["prompt_tokens"], usage["completion_tokens"])


@app.post("/v1/chat/completions")
async def process_request(request:Request_client, authorization:str|None=Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        return error_response("missing gateway api key", 401)
    api_key_id = await db.find_key_id(authorization.removeprefix("Bearer "))
    if api_key_id is None:
        return error_response("invalid gateway api key", 401)

    data=request.model_dump(exclude_none=True)
    headers={"Authorization":f"Bearer {settings.upstream_api_key}"}
    estimated = estimate_tokens(data)
    record_id = await db.insert_pending(api_key_id, request.model, request.stream, estimated)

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
                await db.settle(record_id, "failed", 0)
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
                    await db.settle(record_id, "failed", 0)
                    # 200 已经发出去了，改不了状态码；在流里补一个错误事件，让客户端知道流是断掉的，不是说完了
                    s=json.dumps({"error":{"message":f"upstream failed mid-stream: {type(e).__name__} {e}","type":"gateway_error"}})
                    yield f"data: {s}\n\n"
                except (asyncio.CancelledError, GeneratorExit):
                    # 客户端中途断开：按预估值收。当前任务已经被取消，不屏蔽的话这里的 await 会被立刻再次取消
                    with anyio.CancelScope(shield=True):
                        await db.settle(record_id, "cancelled", estimated)
                    raise
                else:
                    await settle_finished(record_id, usage, estimated)
                finally:
                    await response.aclose()
                    await client.aclose()
            return ClosingStreamingResponse(generator(),media_type="text/event-stream")

        except httpx.RequestError as e:
            await client.aclose()
            await db.settle(record_id, "failed", 0)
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
        await db.settle(record_id, "failed", 0)
        return error_response(f"upstream request failed: {type(e).__name__} {e}", 502)

    if response.status_code == 200:
        try:
            usage = response.json().get("usage")
        except ValueError:
            usage = None
        await settle_finished(record_id, usage, estimated)
    else:
        await db.settle(record_id, "failed", 0)

    # 原样返回上游的响应体：上游返回的不是 JSON 时也不会出错
    return Response(response.content, code, media_type=response.headers.get("content-type"))
