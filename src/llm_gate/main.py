from fastapi import FastAPI
from pydantic import BaseModel
from fastapi.responses import JSONResponse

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
    model:str
    messages:list[dict]
    temperature:float
    stream:bool

@app.post("/v1/chat/completions")
async def process_request(request:Request_client):
    model=request.model
    messages=request.messages
    temperature=request.temperature
    stream=request.stream
    data={
        
        "model":model,
        "messages":messages,
        "temperature":temperature,
        "stream":stream


    }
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
    except httpx.TimeoutException:
        code=502
        return code
        

    return JSONResponse(response.json(),code)






