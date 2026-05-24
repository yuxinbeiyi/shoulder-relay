"""WebSocket relay for 莲心 shoulder device.

PC + ESP32 connect here. Messages forwarded between them.
Supports HTTP health checks (for Render).
"""
import asyncio
import json
import os

from aiohttp import web

pc_conn = None
esp_conn = None


async def handler(request):
    """Handle both WebSocket and HTTP health checks."""
    ws = web.WebSocketResponse(max_msg_size=2**24)
    if ws.can_prepare(request):
        return await ws_handler(request, ws)

    # Health check for Render
    return web.Response(text="OK")


async def ws_handler(request, ws):
    global pc_conn, esp_conn

    role = None
    try:
        await ws.prepare(request)

        # First message must be identity
        msg = await asyncio.wait_for(ws.receive(), timeout=15)
        if msg.type != web.WSMsgType.TEXT:
            return ws

        identity = msg.data.strip()
        if identity == "PC":
            role = "PC"
            pc_conn = ws
        elif identity == "ESP32":
            role = "ESP32"
            esp_conn = ws
        else:
            return ws

        print(f"[{role}] connected")
        await ws.send_str(f"WELCOME:{role}")

        async for msg in ws:
            target = esp_conn if role == "PC" else pc_conn
            if target is None or target.closed:
                continue

            if msg.type == web.WSMsgType.TEXT:
                await target.send_str(msg.data)
            elif msg.type == web.WSMsgType.BINARY:
                await target.send_bytes(msg.data)

    except asyncio.TimeoutError:
        print(f"[?] timeout waiting for identity")
    except Exception as e:
        if role:
            print(f"[{role}] error: {e}")
    finally:
        if role == "PC" and pc_conn == ws:
            pc_conn = None
            print("[PC] disconnected")
        if role == "ESP32" and esp_conn == ws:
            esp_conn = None
            print("[ESP32] disconnected")

    return ws


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8765))
    print(f"Relay starting on port {port}")
    app = web.Application()
    app.router.add_get("/", handler)
    web.run_app(app, port=port)
