"""假上游：模仿 OpenAI 兼容的 /chat/completions，用 model 字段选择要注入的故障。

手动启动：uv run uvicorn tests.fake_upstream:app --port 9000

model 取值：
- fake-timeout：睡 2 秒再返回，用来触发网关超时
- fake-slow-ok：睡 0.3 秒再正常返回（流式和非流式都行），让并发请求在上游那里重叠，用来测 TPM 预扣
- fake-500：返回 500
- fake-401 / fake-402：返回 401 / 402，模拟上游 key 无效或余额不足
- fake-400：返回 400，模拟客户端参数错误
- fake-stream-slow：流式慢速发送 20 块数据，并记录发送块数和连接关闭事件，用来测客户端中途断开
- fake-stream-break：发 1 块后直接断开连接，模拟上游流到一半崩掉
- fake-stream-stall：发 1 块后卡住 2 秒不再发，用来触发网关的读超时
- fake-stream-deepseek：模仿 DeepSeek，usage 挂在最后一个内容块上，不管有没有 include_usage 都带
- 其他：stream=True 时返回 3 行 SSE 流，请求带 include_usage 时像 OpenAI 一样多发一个 choices 为空的 usage 块；
  否则返回普通 JSON
"""

import asyncio
import json
import threading

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI()

USAGE = {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}

stream_state = {
    "chunks_sent": 0,
    "closed": threading.Event(),
}


@app.post("/chat/completions")
async def chat_completions(request: Request):
    body = await request.json()
    model = body.get("model")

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

    if model in ("fake-stream-break", "fake-stream-stall"):
        async def broken_stream():
            yield 'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n'
            if model == "fake-stream-stall":
                await asyncio.sleep(2)
            # 生成器抛异常时，uvicorn 会直接断开连接，不发 chunked 编码的结束标记，
            # 网关那边的 httpx 会把它当成连接异常中断
            raise RuntimeError("fake upstream crashed mid-stream")

        return StreamingResponse(broken_stream(), media_type="text/event-stream")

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
