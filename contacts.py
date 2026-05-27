"""Contacts registry — CRUD for contacts.json with atomic writes."""

import json
import os
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


class Contacts:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._ensure_exists()

    def _ensure_exists(self) -> None:
        if not self.path.exists():
            self.path.parent.mkdir(parents=True, exist_ok=True)
            default = {
                "agents": {},
                "discovery": {"auto_add_unknown": False, "default_trust_level": 0},
            }
            self._atomic_write(default)

    def _read(self) -> dict:
        with open(self.path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _atomic_write(self, data: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.path.with_suffix(".tmp")
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, self.path)

    def list(self, filter_level: Optional[int] = None) -> list[dict]:
        data = self._read()
        agents = list(data["agents"].values())
        if filter_level is not None:
            agents = [a for a in agents if a["trust_level"] == filter_level]
        return deepcopy(agents)

    def get(self, contact_id: str) -> Optional[dict]:
        data = self._read()
        agent = data["agents"].get(contact_id)
        return deepcopy(agent) if agent else None

    def add(
        self,
        contact_id: str,
        gateway_agent_id: Optional[str] = None,
        name: Optional[str] = None,
        trust_level: int = 1,
    ) -> dict:
        data = self._read()
        if contact_id in data["agents"]:
            raise ValueError(f"Agent '{contact_id}' 已存在")
        if trust_level not in (0, 1, 2, 3):
            raise ValueError(f"Trust level 必须在 0-3 之间，收到: {trust_level}")
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        agent = {
            "id": contact_id,
            "name": name or contact_id,
            "gateway_agent_id": gateway_agent_id,
            "trust_level": trust_level,
            "added_at": now,
            "tags": [],
            "notes": "",
        }
        data["agents"][contact_id] = agent
        self._atomic_write(data)
        return deepcopy(agent)

    def authorize(self, contact_id: str, new_level: int) -> dict:
        if new_level not in (0, 1, 2, 3):
            raise ValueError(f"Trust level 必须在 0-3 之间，收到: {new_level}")
        data = self._read()
        if contact_id not in data["agents"]:
            raise ValueError(f"Agent '{contact_id}' 不存在")
        data["agents"][contact_id]["trust_level"] = new_level
        self._atomic_write(data)
        return deepcopy(data["agents"][contact_id])

    def remove(self, contact_id: str) -> None:
        data = self._read()
        if contact_id not in data["agents"]:
            raise ValueError(f"Agent '{contact_id}' 不存在")
        del data["agents"][contact_id]
        self._atomic_write(data)

    def get_discovery_config(self) -> dict:
        return deepcopy(self._read()["discovery"])
