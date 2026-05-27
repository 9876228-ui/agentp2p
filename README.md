# Agent P2P

Cross-machine agent communication via WebSocket relay with tiered trust authorization.

## Architecture

- **Relay Server** (`relay_server.py`) — WebSocket relay for agent discovery, pairing, and message routing
- **Relay Client** (`relay_client.py`) — Async WebSocket client for agents
- **MCP Server** (`server.py`) — MCP-compatible server exposing 10 tools (contact management, messaging, pairing)
- **Authorization** (`authorization.py`) — 4-level trust model: unknown → observer → collaborator → executor
- **Contacts** (`contacts.py`) — CRUD registry for agent contacts
- **Message Log** (`message_log.py`) — Append-only JSONL log with automatic sensitive data redaction

## Quick Start

```bash
# Start relay server
python relay_server.py

# Start agentp2p MCP server
RELAY_URL=ws://127.0.0.1:8765 AGENTP2P_ID=my-agent AGENTP2P_NAME=MyAgent python server.py
```

## Pairing Flow

1. Agent A calls `pair_generate` → gets a 6-digit code
2. Agent B calls `pair_join` with that code
3. Both agents auto-add each other as contacts at trust level 2 (collaborator)

## Trust Levels

| Level | Name | Can Send | Can Receive | Context | Execute |
|-------|------|----------|-------------|---------|---------|
| 0 | unknown | no | no | none | no |
| 1 | observer | no | yes | none | no |
| 2 | collaborator | yes | yes | minimal | no |
| 3 | executor | yes | yes | full | yes |

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `RELAY_URL` | `ws://127.0.0.1:8765` | Relay server WebSocket URL |
| `RELAY_HOST` | `0.0.0.0` | Relay server bind host |
| `RELAY_PORT` | `8765` | Relay server port |
| `AGENTP2P_ID` | `main` | Agent identity |
| `AGENTP2P_NAME` | (agent_id) | Agent display name |
| `AGENTP2P_LOG_PATH` | `../agentp2p_messages.jsonl` | Message log path |
| `RELAY_PEERS_FILE` | `config/relay_peers.json` | Peer persistence file |
