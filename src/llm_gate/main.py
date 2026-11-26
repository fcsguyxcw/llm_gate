from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict
from fastapi.responses import JSONResponse, Response,StreamingResponse
import json
import httpx
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    upstream_base_url: str = "https://api.deepseek.com"
    upstream_api_key: str
    upstream_timeout: float = 60.0


settings = Settings()

app=FastAPI()

class Request_client(BaseModel):
    # extra="allow"：tools、max_tokens 等没在这里列出的字段也收下，原样转给上游
    model_config = ConfigDict(extra="allow")

    model:str
    messages:list[dict]
    temperature:float|None=None
    stream:bool=False


def error_response(message:str, code:int):
    return JSONResponse({"error":{"message":message,"type":"gateway_error"}}, code)


@app.post("/v1/chat/completions")
async def process_request(request:Request_client):
    data=request.model_dump(exclude_none=True)
    headers={"Authorization":f"Bearer {settings.upstream_api_key}"}
    if request.stream:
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
                return Response(s, code, media_type=response.headers.get("content-type"))

            async def generator():
                try:
                    async for chunk in response.aiter_bytes():
                        yield chunk
                except httpx.RequestError as e:
                    # 200 已经发出去了，改不了状态码；在流里补一个错误事件，让客户端知道流是断掉的，不是说完了
                    s=json.dumps({"error":{"message":f"upstream failed mid-stream: {type(e).__name__} {e}","type":"gateway_error"}})
                    yield f"data: {s}\n\n"
                finally:
                    await response.aclose()
                    await client.aclose()
            return StreamingResponse(generator(),media_type="text/event-stream")

        except httpx.RequestError as e:
            await client.aclose()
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
        return error_response(f"upstream request failed: {type(e).__name__} {e}", 502)

    # 原样返回上游的响应体，不解析：上游返回的不是 JSON 时也不会出错
    return Response(response.content, code, media_type=response.headers.get("content-type"))
