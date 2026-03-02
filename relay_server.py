"""
Remote Support — Relay Server
==============================
Host this on any cheap VPS / cloud server (AWS, DigitalOcean, Render, etc.)

How it works:
  1. Agent connects  → relay assigns a 6-char session code (e.g. "ABC123")
  2. Agent shows code to user → user shares it with technician
  3. Controller connects with that code → relay pairs them
  4. Relay pipes all data between agent and controller

Run:
  pip install websockets
  python relay_server.py

Default port: 8765  (open this port in your firewall/security group)
"""

import asyncio
import websockets
import json
import random
import string
import logging
import os

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s  %(message)s",
                    datefmt="%H:%M:%S")

PORT = int(os.environ.get("PORT", 8765))   # Railway sets PORT automatically

# sessions = { "ABC123": { "agent": websocket, "controller": websocket or None } }
sessions: dict = {}


def generate_code(length=6) -> str:
    chars = string.ascii_uppercase + string.digits
    while True:
        code = "".join(random.choices(chars, k=length))
        if code not in sessions:
            return code


async def pipe(src, dst):
    """Forward all messages from src → dst until connection closes."""
    try:
        async for message in src:
            await dst.send(message)
    except websockets.exceptions.ConnectionClosed:
        pass


async def handle(websocket):
    try:
        # First message must identify the role
        raw = await websocket.recv()
        data = json.loads(raw)
        role = data.get("role")

        # ── AGENT connects ────────────────────────────────────────────────────
        if role == "agent":
            code = generate_code()
            sessions[code] = {"agent": websocket, "controller": None}
            logging.info(f"Agent connected  →  code={code}")

            # Tell agent its session code
            await websocket.send(json.dumps({"type": "code", "code": code}))

            # Wait until a controller pairs, or agent disconnects
            try:
                while sessions.get(code, {}).get("controller") is None:
                    # keep-alive: wait briefly then check again
                    await asyncio.sleep(0.5)
                    # ping agent to detect disconnection
                    try:
                        await asyncio.wait_for(websocket.ping(), timeout=5)
                    except Exception:
                        raise websockets.exceptions.ConnectionClosed(None, None)

                controller_ws = sessions[code]["controller"]
                logging.info(f"Session {code} paired — starting relay")

                # Pipe data both ways simultaneously
                await asyncio.gather(
                    pipe(websocket, controller_ws),
                    pipe(controller_ws, websocket),
                )

            finally:
                logging.info(f"Session {code} ended (agent disconnected)")
                ctrl = sessions.get(code, {}).get("controller")
                if ctrl:
                    await ctrl.close()
                sessions.pop(code, None)

        # ── CONTROLLER connects ───────────────────────────────────────────────
        elif role == "controller":
            code = data.get("code", "").strip().upper()

            if code not in sessions:
                await websocket.send(json.dumps({"type": "error",
                                                  "msg": "Invalid session code"}))
                return

            if sessions[code]["controller"] is not None:
                await websocket.send(json.dumps({"type": "error",
                                                  "msg": "Session already has a controller"}))
                return

            sessions[code]["controller"] = websocket
            logging.info(f"Controller joined session {code}")

            # Notify controller that pairing is done
            await websocket.send(json.dumps({"type": "paired"}))

            # Keep alive until agent ends session
            try:
                await asyncio.Future()
            except Exception:
                pass
            finally:
                logging.info(f"Controller left session {code}")
                if code in sessions:
                    sessions[code]["controller"] = None

        else:
            await websocket.send(json.dumps({"type": "error",
                                              "msg": "Unknown role"}))

    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        logging.error(f"Error: {e}")


async def main():
    logging.info(f"Relay server started on port {PORT}")
    logging.info("Waiting for agents and controllers...")
    async with websockets.serve(handle, "0.0.0.0", PORT):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
