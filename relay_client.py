"""Relay Client — async WebSocket client for agentp2p relay communication."""

import asyncio
import json

import websockets


class RelayClient:
    def __init__(self, url: str = "ws://127.0.0.1:8765"):
        self.url = url
        self.ws = None
        self.agent_id = None
        self.incoming = asyncio.Queue()
        self._responses = asyncio.Queue()
        self._listen_task = None
        self._pending_type: str | None = None
        self._lock = asyncio.Lock()

    # -- public API -------------------------------------------------------

    async def connect(self, agent_id: str, name: str = "") -> dict:
        try:
            self.ws = await websockets.connect(self.url)
            self.agent_id = agent_id
            await self._send({"type": "connect", "agent_id": agent_id, "name": name or agent_id})
            self._listen_task = asyncio.create_task(self._read_loop())
            return await self._wait_response("connected")
        except Exception:
            self.ws = None
            self.agent_id = None
            raise

    async def pair_generate(self) -> dict:
        self._ensure_connected()
        await self._send({"type": "pair_generate"})
        return await self._wait_response("pair_generated")

    async def pair_join(self, code: str) -> dict:
        self._ensure_connected()
        await self._send({"type": "pair_join", "code": code})
        return await self._wait_response("paired")

    async def send_message(self, to: str, text: str, context: dict = None) -> dict:
        self._ensure_connected()
        await self._send({
            "type": "msg_send",
            "to": to,
            "text": text,
            "context": context or {},
        })
        return await self._wait_response("sent", timeout=5)

    async def discover(self) -> list[dict]:
        self._ensure_connected()
        await self._send({"type": "agent_discover"})
        resp = await self._wait_response("agents")
        return resp.get("agents", [])

    async def close(self):
        if self._listen_task:
            self._listen_task.cancel()
            try:
                await self._listen_task
            except asyncio.CancelledError:
                pass
        if self.ws:
            await self.ws.close()
            self.ws = None
        self.agent_id = None

    # -- internal ---------------------------------------------------------

    def _ensure_connected(self):
        if not self.ws or not self.agent_id:
            raise RuntimeError("未连接到 relay，请先调用 connect()")

    async def _send(self, msg: dict):
        await self.ws.send(json.dumps(msg, ensure_ascii=False))

    async def _read_loop(self):
        try:
            async for raw in self.ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                msg_type = msg.get("type")
                # If there is a pending request expecting this type, route as
                # a direct response; otherwise "message" and "paired" are
                # pushed notifications that go to the incoming queue.
                if self._pending_type is not None and msg_type == self._pending_type:
                    self._pending_type = None
                    await self._responses.put(msg)
                elif msg_type in ("message", "paired"):
                    await self.incoming.put(msg)
                else:
                    await self._responses.put(msg)
        except websockets.exceptions.ConnectionClosed:
            pass
        except asyncio.CancelledError:
            pass

    async def _wait_response(self, expected_type: str = None, timeout: float = 10):
        async with self._lock:
            self._pending_type = expected_type
            try:
                msg = await asyncio.wait_for(self._responses.get(), timeout=timeout)
            finally:
                if self._pending_type == expected_type:
                    self._pending_type = None
            if msg.get("type") == "error":
                raise RuntimeError(msg["message"])
            if expected_type and msg.get("type") != expected_type:
                raise RuntimeError(f"Expected {expected_type}, got {msg.get('type')}: {msg}")
            return msg
