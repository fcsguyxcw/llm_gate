"""假上游：模仿 OpenAI 兼容的 /chat/completions，用 model 字段选择要注入的故障。

手动启动：uv run uvicorn tests.fake_upstream:app --port 9000

model 取值：
- fake-timeout：睡 2 秒再返回，用来触发网关超时
- fake-500：返回 500
- fake-401：返回 401，模拟上游 key 无效
- 其他：返回 200，并把收到的请求体和 Authorization 头原样放进响应，方便测试检查网关转发了什么
"""

import asyncio

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI()


@app.post("/chat/completions")
async def chat_completions(request: Request):
    body = await request.json()
    model = body.get("model")

    if model == "fake-timeout":
        await asyncio.sleep(2)
    if model == "fake-500":
        return JSONResponse({"error": {"message": "fake upstream error"}}, status_code=500)
    if model == "fake-401":
        return JSONResponse({"error": {"message": "invalid api key"}}, status_code=401)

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
        "received_body": body,
        "received_authorization": request.headers.get("authorization"),
    }
