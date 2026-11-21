from fastapi import FastAPI
from pydantic import BaseModel
from fastapi.responses import JSONResponse

import httpx
import os


api_key=os.getenv("DEEPSEEK_API_KEY")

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
    headers={"Authorization":f"Bearer {api_key}"}
    try:
        async with httpx.AsyncClient() as client:
            response=await client.post(
                url="https://api.deepseek.com/chat/completions",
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






