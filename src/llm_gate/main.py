from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict
from fastapi.responses import JSONResponse, Response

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
    if request.stream:
        return error_response("streaming is not supported yet", 501)

    data=request.model_dump(exclude_none=True)
    headers={"Authorization":f"Bearer {settings.upstream_api_key}"}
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
