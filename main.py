import os
from fastapi import FastAPI, HTTPException, Request, Response, Form, Cookie, WebSocket, WebSocketDisconnect, Query
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
import httpx
from pydantic import BaseModel
from typing import Optional
from jose import jwt
import asyncio
import websockets
import json
import messages_pb2

app = FastAPI()

app.mount("/static", StaticFiles(directory="static"), name="static")


CLIENT_ID = "61050ea2af1a7248e9f0"
CLIENT_SECRET = "cdeb05901e5b805fad8c8a164a7faff16a5ccc48"

CASDOOR_URL = os.environ.get("CASDOOR_URL", "https://localhost")
REDIRECT_URI = "http://localhost:8080/static/index.html"
ORGANIZATION = "built-in"
APPLICATION_NAME = "app-built-in"

httpx_client = httpx.AsyncClient(verify=False)

class LoginRequest(BaseModel):
    code: str

@app.get("/", response_class=RedirectResponse)
async def root():
    return RedirectResponse(url="/static/index.html")

@app.post("/login")
async def login(request: Request):

    body = await request.json()
    code = body.get("code")
    
    if not code:
        raise HTTPException(status_code=400, detail="Code is missing")

    token_url = f"{CASDOOR_URL}/api/login/oauth/access_token"
    
    data = {
        "grant_type": "authorization_code",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "code": code,
        "redirect_uri": REDIRECT_URI,
    }
    
    response = await httpx_client.post(token_url, data=data)
    
    if response.status_code != 200:
        print(f"Error from Casdoor: {response.text}")
        raise HTTPException(status_code=400, detail="Failed to obtain token from IAM platform")
        
    token_data = response.json()
    access_token = token_data.get("access_token")
    
    if not access_token:
        raise HTTPException(status_code=400, detail="No access token in response")

    return JSONResponse(content={"access_token": access_token})


jwks_cache = None

async def get_jwks():
    global jwks_cache
    if not jwks_cache:
        try:
            jwks_uri = f"{CASDOOR_URL}/.well-known/jwks"
            
            jwks_response = await httpx_client.get(jwks_uri)
            jwks_response.raise_for_status()
            jwks_cache = jwks_response.json()
        except Exception as e:
            print(f"Error fetching JWKS: {e}")
            raise HTTPException(status_code=500, detail="Failed to fetch JWKS for token validation")
    return jwks_cache

@app.get("/user-info")
async def user_info(request: Request):
    auth_header = request.headers.get("Authorization")
    
    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Unauthorized")
        
    token = auth_header.split(" ")[1]

    jwks = await get_jwks()

    try:
        casdoor_user_info = jwt.decode(
            token,
            jwks,
            algorithms=["RS256"],
            options={"verify_aud": False}
        )
    except jwt.JWTError as e:
        print(f"JWT Validation Error: {e}")
        raise HTTPException(status_code=401, detail="Unauthorized - Invalid Token Signature")

    mapped_info = {
        "userid": casdoor_user_info.get("sub"),
        "username": casdoor_user_info.get("preferred_username") or casdoor_user_info.get("name") or "Unknown"
    }
    
    mapped_info["original_casdoor_info"] = casdoor_user_info
    
    return mapped_info

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: str = Query(...)):
    jwks = await get_jwks()
    try:
        casdoor_user_info = jwt.decode(
            token,
            jwks,
            algorithms=["RS256"],
            options={"verify_aud": False}
        )
    except Exception as e:
        print(f"WebSocket JWT Error: {e}")
        await websocket.close(code=1008)
        return

    await websocket.accept()
    
    binance_ws_url = "wss://stream.binance.com:9443/ws"
    
    try:
        async with websockets.connect(binance_ws_url) as b_ws:
            async def listen_to_client():
                try:
                    while True:
                        data = await websocket.receive_bytes()
                        message = messages_pb2.WsMessage()
                        message.ParseFromString(data)
                        
                        if message.HasField('subscribe'):
                            symbols = list(message.subscribe.symbols)
                            if symbols:
                                payload = {
                                    "method": "SUBSCRIBE",
                                    "params": [f"{s.lower()}@trade" for s in symbols],
                                    "id": 1
                                }
                                await b_ws.send(json.dumps(payload))
                except WebSocketDisconnect:
                    pass
                except Exception as e:
                    print(f"Error reading from client: {e}")

            async def listen_to_binance():
                try:
                    while True:
                        msg = await b_ws.recv()
                        data = json.loads(msg)
                        if 'e' in data and data['e'] == 'trade':
                            price_update = messages_pb2.PriceUpdate(
                                symbol=data['s'],
                                price=data['p'],
                                timestamp=data['T']
                            )
                            ws_msg = messages_pb2.WsMessage(update=price_update)
                            await websocket.send_bytes(ws_msg.SerializeToString())
                except websockets.ConnectionClosed:
                    pass
                except Exception as e:
                    print(f"Error reading from Binance: {e}")
                    
            task1 = asyncio.create_task(listen_to_client())
            task2 = asyncio.create_task(listen_to_binance())
            
            done, pending = await asyncio.wait(
                [task1, task2],
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
    except Exception as e:
        print(f"Failed to connect to Binance: {e}")
    finally:
        if not websocket.client_state.name == "DISCONNECTED":
            await websocket.close()
