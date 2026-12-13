"""假上游：模仿 OpenAI 兼容的 /chat/completions，用 model 字段选择要注入的故障。

手动启动：uv run uvicorn tests.fake_upstream:app --port 9000

model 取值：
- fake-timeout：睡 2 秒再返回，用来触发网关超时
- fake-slow-ok：睡 0.3 秒再正常返回（流式和非流式都行），让并发请求在上游那里重叠，用来测 TPM 预扣
- fake-500：返回 500
- fake-401 / fake-402：返回 401 / 402，模拟上游 key 无效或余额不足
- fake-400：返回 400，模拟客户端参数错误
- fake-429：返回 429，模拟上游在限网关的流
- fake-500-once：第一次返回 500，之后正常返回，模拟一次性的抖动（计数在 calls 里，每个测试前清空）
- fake-stream-empty：回了 200，但第一块数据之前就断开
- fake-stream-slow：流式慢速发送 20 块数据，并记录发送块数和连接关闭事件，用来测客户端中途断开
- fake-stream-break：发 1 块后直接断开连接，模拟上游流到一半崩掉
- fake-stream-stall：发 1 块后卡住 2 秒不再发，用来触发网关的读超时
- fake-stream-no-done：发 1 块后正常关闭连接，但没发 data: [DONE]，模拟上游没说完就结束了
- fake-stream-bad-json：发 1 块后发一行不是 JSON 的 data:，再发 [DONE]
- fake-stream-not-object：发 1 块后发一行是 JSON 但不是对象的 data: null，再发 [DONE]
- fake-stream-deepseek：模仿 DeepSeek，usage 挂在最后一个内容块上，不管有没有 include_usage 都带
- fake-bench：压测用（bench/load.py）。流式固定发 BENCH_CHUNKS 块、每块间隔 BENCH_INTERVAL 秒，最后发 usage 和 [DONE]
- 其他：stream=True 时返回 3 行 SSE 流，请求带 include_usage 时像 OpenAI 一样多发一个 choices 为空的 usage 块；
  否则返回普通 JSON
"""

import asyncio
import json
import threading
from collections import Counter

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI()

# 上面列出的所有故障模型。测试里每个都配成一条只有一个上游的同名路由（tests/conftest.py）
MODELS = (
    "fake-ok", "fake-timeout", "fake-slow-ok", "fake-500", "fake-401", "fake-402", "fake-400",
    "fake-stream-slow", "fake-stream-break", "fake-stream-stall", "fake-stream-deepseek",
    "fake-429", "fake-500-once", "fake-stream-empty", "fake-stream-no-done", "fake-stream-bad-json",
    "fake-stream-not-object",
)

# 每个 model 被请求了几次
calls: Counter[str] = Counter()

USAGE = {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}

BENCH_CHUNKS = 20
BENCH_INTERVAL = 0.05

stream_state = {
    "chunks_sent": 0,
    "closed": threading.Event(),
}


@app.post("/chat/completions")
async def chat_completions(request: Request):
    body = await request.json()
    model = body.get("model")
    calls[model] += 1

    if model == "fake-timeout":
        await asyncio.sleep(2)
    if model == "fake-slow-ok":
        await asyncio.sleep(0.3)
    if model == "fake-500":
        return JSONResponse({"error": {"message": "fake upstream error"}}, status_code=500)
    if model == "fake-401":
        return JSONResponse({"error": {"message": "invalid api key"}}, status_code=401)
    if model == "fake-402":
        return JSONResponse({"error": {"message": "insufficient balance"}}, status_code=402)
    if model == "fake-429":
        return JSONResponse({"error": {"message": "rate limited"}}, status_code=429)
    if model == "fake-500-once" and calls[model] == 1:
        return JSONResponse({"error": {"message": "fake upstream error"}}, status_code=500)
    if model == "fake-400":
        return JSONResponse({"error": {"message": "invalid model"}}, status_code=400)

    if model == "fake-stream-slow":
        stream_state["chunks_sent"] = 0
        stream_state["closed"].clear()

        async def slow_stream():
            try:
                for i in range(20):
                    stream_state["chunks_sent"] += 1
                    # 发足够大的块填满本地 socket 缓冲区，如果对端没关连接，仍能发完；关了连接就会报错中断
                    yield f'data: {json.dumps({"choices": [{"index": 0, "delta": {"content": f"{i}-" + "x" * 65536}}]})}\n\n'
                    await asyncio.sleep(0.05)
            finally:
                stream_state["closed"].set()

        return StreamingResponse(slow_stream(), media_type="text/event-stream")

    if model == "fake-stream-empty":
        async def empty_stream():
            # 响应头已经发出（200），第一块之前就抛异常，uvicorn 直接断开连接
            raise RuntimeError("fake upstream crashed before the first chunk")
            yield  # 有 yield 才是生成器

        return StreamingResponse(empty_stream(), media_type="text/event-stream")

    if model in ("fake-stream-break", "fake-stream-stall"):
        async def broken_stream():
            yield 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n'
            if model == "fake-stream-stall":
                await asyncio.sleep(2)
            # 生成器抛异常时，uvicorn 会直接断开连接，不发 chunked 编码的结束标记，
            # 网关那边的 httpx 会把它当成连接异常中断
            raise RuntimeError("fake upstream crashed mid-stream")

        return StreamingResponse(broken_stream(), media_type="text/event-stream")

    if model in ("fake-stream-no-done", "fake-stream-bad-json", "fake-stream-not-object"):
        async def truncated_stream():
            yield 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n'
            if model in ("fake-stream-bad-json", "fake-stream-not-object"):
                yield "data: {not json\n\n" if model == "fake-stream-bad-json" else "data: null\n\n"
                yield "data: [DONE]\n\n"
            # fake-stream-no-done：生成器正常结束，HTTP 响应完整关闭，只是少了 [DONE]

        return StreamingResponse(truncated_stream(), media_type="text/event-stream")

    if model == "fake-bench":
        async def bench_stream():
            for i in range(BENCH_CHUNKS):
                await asyncio.sleep(BENCH_INTERVAL)
                yield f'data: {json.dumps({"choices": [{"index": 0, "delta": {"content": f"tok{i} "}}]})}\n\n'
            usage = {"prompt_tokens": 5, "completion_tokens": BENCH_CHUNKS, "total_tokens": 5 + BENCH_CHUNKS}
            yield f'data: {json.dumps({"choices": [], "usage": usage})}\n\n'
            yield "data: [DONE]\n\n"

        return StreamingResponse(bench_stream(), media_type="text/event-stream")

    if model == "fake-stream-deepseek":
        async def deepseek_stream():
            yield 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}],"usage":null}\n\n'
            yield f'data: {json.dumps({"choices": [{"index": 0, "delta": {"content": ""}}], "usage": USAGE})}\n\n'
            yield "data: [DONE]\n\n"

        return StreamingResponse(deepseek_stream(), media_type="text/event-stream")

    if body.get("stream"):
        include_usage = (body.get("stream_options") or {}).get("include_usage")

        async def normal_stream():
            yield 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n'
            yield 'data: {"choices":[{"index":0,"delta":{"content":" world"}}]}\n\n'
            if include_usage:
                yield f'data: {json.dumps({"choices": [], "usage": USAGE})}\n\n'
            yield "data: [DONE]\n\n"

        return StreamingResponse(normal_stream(), media_type="text/event-stream")

    return {
        "id": "chatcmpl-fake",
        "object": "chat.completion",
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "hello from fake upstream"},
                "finish_reason": "stop",
            }
        ],
        "usage": USAGE,
        "received_body": body,
        "received_authorization": request.headers.get("authorization"),
    }
