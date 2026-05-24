"""WebSocket relay for 莲心 shoulder device.

One PC + one ESP32 connect here. Messages are forwarded between them.
Designed for Render free tier.
"""
import asyncio
import json
import os
import sys

try:
    import websockets
except ImportError:
    print("pip install websockets")
    sys.exit(1)

# Each role keeps at most one active connection
pc_conn = None
esp_conn = None


async def handler(ws):
    global pc_conn, esp_conn

    role = None
    try:
        # First message must be identity: "PC" or "ESP32"
        msg = await asyncio.wait_for(ws.recv(), timeout=15)
        msg = msg.decode() if isinstance(msg, bytes) else msg

        if msg == "PC":
            role = "PC"
            pc_conn = ws
        elif msg == "ESP32":
            role = "ESP32"
            esp_conn = ws
        else:
            await ws.close(1008, "invalid identity")
            return

        print(f"[{role}] connected")
        await ws.send(f"WELCOME:{role}")

        # Forward messages between PC and ESP32
        async for raw in ws:
            msg = raw if isinstance(raw, bytes) else (
                raw.encode() if isinstance(raw, str) else raw
            )

            if role == "PC" and esp_conn is not None:
                await esp_conn.send(msg)
            elif role == "ESP32" and pc_conn is not None:
                await pc_conn.send(msg)

    except asyncio.TimeoutError:
        print(f"[?] timeout waiting for identity")
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        print(f"[{role or '?'}] error: {e}")
    finally:
        if role == "PC" and pc_conn == ws:
            pc_conn = None
            print("[PC] disconnected")
        if role == "ESP32" and esp_conn == ws:
            esp_conn = None
            print("[ESP32] disconnected")


async def main():
    port = int(os.environ.get("PORT", 8765))
    print(f"Relay starting on port {port}")
    async with websockets.serve(
        handler,
        "0.0.0.0",
        port,
        ping_interval=25,
        ping_timeout=10,
        max_size=2**24,  # 16MB for photo
    ):
        print("Relay ready")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
