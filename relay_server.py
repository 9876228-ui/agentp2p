#!/usr/bin/env python3
"""Agent P2P Relay Server — WebSocket relay for cross-machine agent communication."""

import asyncio
import json
import os
import secrets
import time
from datetime import datetime, timezone
from pathlib import Path

import websockets
from websockets.asyncio.server import ServerConnection

HOST = os.environ.get("RELAY_HOST", "0.0.0.0")
PORT = int(os.environ.get("RELAY_PORT", "8765"))
CODE_EXPIRY = 300
PEERS_FILE = os.environ.get(
    "RELAY_PEERS_FILE",
    str(Path(__file__).parent / "config" / "relay_peers.json"),
)


class RelayServer:
    def __init__(self, host: str = HOST, port: int = PORT):
        self.host = host
        self.port = port
        self.pending_pairs: dict[str, dict] = {}
        self.connections: dict[str, ServerConnection] = {}
        self.peers: dict[str, set[str]] = {}
        self.agent_names: dict[str, str] = {}
        self._load_peers()

    # -- public API -------------------------------------------------------

    async def start(self):
        async def _cleanup_expired(self):
            """Periodically remove expired pairing codes."""
            while True:
                await asyncio.sleep(60)
                now = time.time()
                expired = [c for c, p in self.pending_pairs.items() if now > p["expires_at"]]
                for c in expired:
                    del self.pending_pairs[c]

        cleanup_task = asyncio.create_task(_cleanup_expired(self))
        try:
            async with websockets.serve(self._handle, self.host, self.port):
                await asyncio.Future()
        finally:
            cleanup_task.cancel()

    # -- internal ---------------------------------------------------------

    async def _handle(self, ws: ServerConnection):
        agent_id = None
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    await self._send(ws, {"type": "error", "message": "invalid json"})
                    continue
                agent_id = await self._dispatch(ws, msg, agent_id)
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            if agent_id:
                self.connections.pop(agent_id, None)
                self.agent_names.pop(agent_id, None)

    async def _dispatch(self, ws, msg, agent_id):
        msg_type = msg.get("type")

        if msg_type != "connect" and agent_id is None:
            await self._send(ws, {"type": "error", "message": "not connected"})
            return None

        if msg_type == "connect":
            agent_id = msg["agent_id"]
            self.connections[agent_id] = ws
            self.agent_names[agent_id] = msg.get("name", agent_id)
            await self._send(ws, {"type": "connected", "agent_id": agent_id})
            return agent_id

        if msg_type == "pair_generate":
            code = self._generate_code()
            self.pending_pairs[code] = {
                "agent_id": agent_id,
                "expires_at": time.time() + CODE_EXPIRY,
            }
            await self._send(ws, {
                "type": "pair_generated",
                "code": code,
                "expires_in": CODE_EXPIRY,
            })
            return agent_id

        if msg_type == "pair_join":
            code = msg["code"]
            ok, err_msg = self._validate_pair(code)
            if not ok:
                await self._send(ws, {"type": "error", "message": err_msg})
                return agent_id
            pairing = self.pending_pairs.pop(code, None)
            if pairing is None:
                await self._send(ws, {"type": "error", "message": "配对码已被使用"})
                return agent_id
            peer_id = pairing["agent_id"]
            self.peers.setdefault(agent_id, set()).add(peer_id)
            self.peers.setdefault(peer_id, set()).add(agent_id)
            self._save_peers()
            await self._send(ws, {
                "type": "paired",
                "peer_id": peer_id,
                "peer_name": self.agent_names.get(peer_id, peer_id),
                "trust_level": 2,
            })
            peer_ws = self.connections.get(peer_id)
            if peer_ws:
                await self._send(peer_ws, {
                    "type": "paired",
                    "peer_id": agent_id,
                    "peer_name": self.agent_names.get(agent_id, agent_id),
                    "trust_level": 2,
                })
            return agent_id

        if msg_type == "msg_send":
            to_id = msg.get("to")
            if not to_id:
                await self._send(ws, {"type": "error", "message": "missing 'to' field"})
                return agent_id
            if to_id not in self.peers.get(agent_id, set()):
                await self._send(ws, {"type": "error", "message": f"未配对: {to_id}"})
                return agent_id
            peer_ws = self.connections.get(to_id)
            if peer_ws is None:
                await self._send(ws, {"type": "error", "message": f"{to_id} 不在线"})
                return agent_id
            await self._send(peer_ws, {
                "type": "message",
                "from": agent_id,
                "text": msg.get("text", ""),
                "context": msg.get("context", {}),
                "ts": _now_iso(),
            })
            await self._send(ws, {"type": "sent", "to": to_id})
            return agent_id

        if msg_type == "agent_discover":
            agents = []
            for aid in self.connections:
                if aid == agent_id:
                    continue
                agents.append({
                    "agent_id": aid,
                    "name": self.agent_names.get(aid, aid),
                    "online": True,
                    "paired": aid in self.peers.get(agent_id, set()),
                })
            await self._send(ws, {"type": "agents", "agents": agents})
            return agent_id

        await self._send(ws, {"type": "error", "message": f"unknown type: {msg_type}"})
        return agent_id

    def _generate_code(self) -> str:
        return f"{secrets.randbelow(1_000_000):06d}"

    def _validate_pair(self, code: str) -> tuple[bool, str]:
        pairing = self.pending_pairs.get(code)
        if not pairing:
            return False, "配对码无效或已过期"
        if time.time() > pairing["expires_at"]:
            del self.pending_pairs[code]
            return False, "配对码已过期"
        return True, ""

    async def _send(self, ws, msg: dict):
        await ws.send(json.dumps(msg, ensure_ascii=False))

    # -- persistence ------------------------------------------------------

    def _load_peers(self):
        try:
            with open(PEERS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            self.peers = {k: set(v) for k, v in data.get("peers", {}).items()}
            self.agent_names = data.get("names", {})
        except (FileNotFoundError, json.JSONDecodeError):
            self.peers = {}
            self.agent_names = {}

    def _save_peers(self):
        path = Path(PEERS_FILE)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = {
            "peers": {k: list(v) for k, v in self.peers.items()},
            "names": self.agent_names,
        }
        tmp = path.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


if __name__ == "__main__":
    asyncio.run(RelayServer().start())
