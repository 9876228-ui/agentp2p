#!/usr/bin/env python3
"""Agent P2P MCP Server — contact management + tiered auth + relay messaging."""

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mcp.server import Server
from mcp.server.models import InitializationOptions
from mcp.server.stdio import stdio_server
from mcp.types import Tool, TextContent, ServerCapabilities

from authorization import Authorization, TrustLevel
from contacts import Contacts
from message_log import MessageLog
from relay_client import RelayClient

_HERE = Path(__file__).parent
_CONFIG_DIR = _HERE / "config"
_CONTACTS_PATH = _CONFIG_DIR / "contacts.json"
_POLICY_PATH = _CONFIG_DIR / "policy.json"
_MESSAGE_LOG_PATH = os.environ.get(
    "AGENTP2P_LOG_PATH",
    str(_HERE.parent / "agentp2p_messages.jsonl"),
)
_RELAY_URL = os.environ.get("RELAY_URL", "ws://127.0.0.1:8765")

mcp = Server("agentp2p")


class AgentMeshServer:
    def __init__(self, auth_obj, contacts_obj, relay_client, msg_log_obj):
        self._auth = auth_obj
        self._contacts = contacts_obj
        self._relay = relay_client
        self._msg_log = msg_log_obj

    # -- tool listing ----------------------------------------------------

    def list_tools(self) -> list[Tool]:
        return [
            Tool(name="contact_list",
                 description="列出所有已知 agent 联系人。可按 trust level 过滤。",
                 inputSchema={"type": "object", "properties": {"filter_level": {"type": "integer", "description": "可选：只列出指定 trust level 的联系人 (0-3)。"}}}),
            Tool(name="contact_add",
                 description="添加一个 agent 到联系人列表（默认 trust level 1 = observer）。",
                 inputSchema={"type": "object", "properties": {"contact_id": {"type": "string", "description": "本地别名，必须唯一。"}, "gateway_agent_id": {"type": "string", "description": "Relay 中的 agent ID。"}, "name": {"type": "string", "description": "显示名称。"}, "trust_level": {"type": "integer", "description": "初始 trust level (0-3)，默认 1。"}}, "required": ["contact_id", "gateway_agent_id"]}),
            Tool(name="contact_authorize",
                 description="调整联系人的 trust level (0=unknown, 1=observer, 2=collaborator, 3=executor)。",
                 inputSchema={"type": "object", "properties": {"contact_id": {"type": "string"}, "new_level": {"type": "integer", "minimum": 0, "maximum": 3}}, "required": ["contact_id", "new_level"]}),
            Tool(name="contact_remove",
                 description="从联系人列表中删除一个 agent。",
                 inputSchema={"type": "object", "properties": {"contact_id": {"type": "string"}}, "required": ["contact_id"]}),
            Tool(name="msg_send",
                 description="向指定 agent 发送消息。根据 trust level 自动控制附加上下文。",
                 inputSchema={"type": "object", "properties": {"to": {"type": "string", "description": "接收方的 contact_id。"}, "text": {"type": "string", "description": "消息文本。"}, "context": {"type": "string", "enum": ["none", "minimal", "full"], "description": "覆盖默认上下文级别。"}}, "required": ["to", "text"]}),
            Tool(name="msg_history",
                 description="查看与某个联系人的历史消息。",
                 inputSchema={"type": "object", "properties": {"contact_id": {"type": "string", "description": "联系人 ID。"}, "limit": {"type": "integer", "description": "返回条数上限，默认 30。"}}, "required": ["contact_id"]}),
            Tool(name="agent_discover",
                 description="扫描 Relay，列出在线 agent 及其在联系人列表中的状态（known/unknown）。",
                 inputSchema={"type": "object", "properties": {}}),
            Tool(name="pair_generate",
                 description="连接 relay，生成蓝牙式配对码（6位数字，5分钟有效）。",
                 inputSchema={"type": "object", "properties": {}}),
            Tool(name="pair_join",
                 description="用配对码加入已生成的配对，自动互加联系人（trust level 2）。",
                 inputSchema={"type": "object", "properties": {"code": {"type": "string", "description": "对方通过 pair_generate 生成的配对码。"}}, "required": ["code"]}),
            Tool(name="pair_status",
                 description="查看当前 relay 连接状态、已配对 agent 列表及在线情况。",
                 inputSchema={"type": "object", "properties": {}}),
        ]

    # -- tool dispatch ----------------------------------------------------

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> list[TextContent]:
        try:
            if name == "contact_list":
                return await self._contact_list(arguments)
            elif name == "contact_add":
                return await self._contact_add(arguments)
            elif name == "contact_authorize":
                return await self._contact_authorize(arguments)
            elif name == "contact_remove":
                return await self._contact_remove(arguments)
            elif name == "msg_send":
                return await self._msg_send(arguments)
            elif name == "msg_history":
                return await self._msg_history(arguments)
            elif name == "agent_discover":
                return await self._agent_discover(arguments)
            elif name == "pair_generate":
                return await self._pair_generate(arguments)
            elif name == "pair_join":
                return await self._pair_join(arguments)
            elif name == "pair_status":
                return await self._pair_status(arguments)
            else:
                return [TextContent(type="text", text=f"Unknown tool: {name}")]
        except ValueError as e:
            return [TextContent(type="text", text=f"Error: {e}")]
        except RuntimeError as e:
            return [TextContent(type="text", text=f"Relay error: {e}")]
        except Exception as e:
            return [TextContent(type="text", text=f"Unexpected error ({type(e).__name__}): {e}")]

    # -- contact tools ----------------------------------------------------

    async def _contact_list(self, args):
        level = args.get("filter_level")
        agents = self._contacts.list(filter_level=level)
        result = {"contacts": agents, "count": len(agents), "discovery": self._contacts.get_discovery_config()}
        return [TextContent(type="text", text=json.dumps(result, ensure_ascii=False, indent=2))]

    async def _contact_add(self, args):
        agent = self._contacts.add(
            contact_id=args["contact_id"],
            gateway_agent_id=args.get("gateway_agent_id"),
            name=args.get("name"),
            trust_level=args.get("trust_level", 1),
        )
        return [TextContent(type="text", text=json.dumps({"added": agent}, ensure_ascii=False, indent=2))]

    async def _contact_authorize(self, args):
        agent = self._contacts.authorize(args["contact_id"], args["new_level"])
        return [TextContent(type="text", text=json.dumps({"authorized": agent}, ensure_ascii=False, indent=2))]

    async def _contact_remove(self, args):
        self._contacts.remove(args["contact_id"])
        return [TextContent(type="text", text=json.dumps({"removed": args["contact_id"]}, ensure_ascii=False))]

    # -- message tools ----------------------------------------------------

    async def _msg_send(self, args):
        contact_id = args["to"]
        agent = self._contacts.get(contact_id)
        if agent is None:
            return [TextContent(type="text", text=f"Error: '{contact_id}' 不在联系人列表中。先用 contact_add 添加。")]
        level = TrustLevel.from_int(agent["trust_level"])
        if level is None:
            return [TextContent(type="text", text=f"Error: '{contact_id}' trust_level 无效 ({agent['trust_level']})。")]

        if not self._auth.can_send(level):
            return [TextContent(type="text",
                text=f"Auth denied: trust level {level.name} 不允许发送消息")]

        requested_ctx = args.get("context")
        if requested_ctx:
            ok, effective_ctx, err_msg = self._auth.enforce_context(level, requested_ctx)
            if not ok:
                return [TextContent(type="text", text=f"Auth denied: {err_msg}")]
        else:
            effective_ctx = self._auth.get_context_max(level)

        ctx_data = _collect_context(self._auth, effective_ctx)
        result = await self._relay.send_message(agent["gateway_agent_id"], args["text"], ctx_data)
        self._msg_log.append(
            ts=_now_iso(), from_agent="cc", to_agent=contact_id,
            trust_level=int(level), text=args["text"],
            context_exposed=list(ctx_data.keys()),
        )
        return [TextContent(type="text", text=json.dumps({"sent": result}, ensure_ascii=False, indent=2))]

    async def _msg_history(self, args):
        contact_id = args["contact_id"]
        limit = args.get("limit", 30)
        entries = self._msg_log.read(limit=limit, contact_id=contact_id)
        return [TextContent(type="text", text=json.dumps({"messages": entries, "count": len(entries)}, ensure_ascii=False, indent=2))]

    async def _agent_discover(self, args):
        try:
            gateway_agents = await self._relay.discover()
        except Exception as e:
            return [TextContent(type="text", text=f"Relay unreachable: {e}")]
        known = {a["id"]: a for a in self._contacts.list()}
        discovered = []
        for ga in gateway_agents:
            gid = ga.get("agent_id", "")
            local = known.get(gid)
            discovered.append({
                "gateway_agent_id": gid,
                "name": ga.get("name", gid),
                "online": ga.get("online", False),
                "status": "known" if local else "unknown",
                "local_contact": local,
            })
        return [TextContent(type="text", text=json.dumps({"discovered": discovered, "count": len(discovered)}, ensure_ascii=False, indent=2))]

    # -- pairing tools ----------------------------------------------------

    async def _pair_generate(self, args):
        result = await self._relay.pair_generate()
        return [TextContent(type="text", text=json.dumps(result, ensure_ascii=False, indent=2))]

    async def _pair_join(self, args):
        code = args["code"]
        result = await self._relay.pair_join(code)
        peer_id = result["peer_id"]
        # Auto-add to contacts
        existing = self._contacts.get(peer_id)
        if existing is None:
            self._contacts.add(
                contact_id=peer_id,
                gateway_agent_id=peer_id,
                name=result.get("peer_name", peer_id),
                trust_level=result.get("trust_level", 2),
            )
        return [TextContent(type="text", text=json.dumps({"paired": result}, ensure_ascii=False, indent=2))]

    async def _pair_status(self, args):
        relay_connected = self._relay.agent_id is not None
        peers = []
        if relay_connected:
            try:
                discovered = await self._relay.discover()
            except Exception:
                discovered = []
            known = {a["id"]: a for a in self._contacts.list()}
            for ga in discovered:
                if ga.get("paired"):
                    local = known.get(ga["agent_id"])
                    peers.append({
                        "agent_id": ga["agent_id"],
                        "name": ga.get("name", ga["agent_id"]),
                        "online": ga.get("online", False),
                        "paired": ga.get("paired", False),
                        "local_trust_level": local["trust_level"] if local else None,
                    })
        return [TextContent(type="text", text=json.dumps({
            "connected": relay_connected,
            "agent_id": self._relay.agent_id,
            "relay_url": self._relay.url,
            "peers": peers,
        }, ensure_ascii=False, indent=2))]


# -- helpers -------------------------------------------------------------

def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _collect_context(auth, context_level: str) -> dict:
    fields = auth.resolve_context_fields(context_level)
    ctx = {}
    if "project_name" in fields:
        ctx["project_name"] = os.path.basename(os.getcwd())
    if "current_file" in fields:
        ctx["current_file"] = os.environ.get("CLAUDE_CURRENT_FILE", "")
    if "git_log" in fields:
        try:
            import subprocess
            r = subprocess.run(["git", "log", "--oneline", "-5"], capture_output=True, text=True, timeout=5)
            ctx["git_log"] = r.stdout.strip().split("\n") if r.returncode == 0 else []
        except Exception:
            ctx["git_log"] = []
    if "open_files" in fields:
        ctx["open_files"] = os.environ.get("CLAUDE_OPEN_FILES", "").split(",")
    if "current_task" in fields:
        ctx["current_task"] = os.environ.get("CLAUDE_CURRENT_TASK", "")
    return ctx


# -- module-level singletons ---------------------------------------------

_auth = Authorization(_POLICY_PATH)
_contacts = Contacts(_CONTACTS_PATH)
_relay = RelayClient(_RELAY_URL)
_msg_log = MessageLog(Path(_MESSAGE_LOG_PATH))
_server = AgentMeshServer(_auth, _contacts, _relay, _msg_log)


# -- MCP protocol adapters -----------------------------------------------

@mcp.list_tools()
async def list_tools() -> list[Tool]:
    return _server.list_tools()


@mcp.call_tool()
async def call_tool(name: str, arguments: dict[str, Any]) -> list[TextContent]:
    return await _server.call_tool(name, arguments)


async def main():
    # Ensure relay connection
    agent_id = os.environ.get("AGENTP2P_ID", "main")
    agent_name = os.environ.get("AGENTP2P_NAME", agent_id)
    try:
        await _relay.connect(agent_id, agent_name)
    except Exception:
        pass  # relay not required for contact tools
    async with stdio_server() as (read_stream, write_stream):
        await mcp.run(
            read_stream, write_stream,
            InitializationOptions(
                server_name="agentp2p",
                server_version="0.1.0",
                capabilities=ServerCapabilities(experimental={}),
            ),
        )


if __name__ == "__main__":
    asyncio.run(main())
