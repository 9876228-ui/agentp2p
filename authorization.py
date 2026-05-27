"""Trust-level authorization engine. Pure functions, no I/O."""

import json
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import Optional


class TrustLevel(IntEnum):
    UNKNOWN = 0
    OBSERVER = 1
    COLLABORATOR = 2
    EXECUTOR = 3

    @classmethod
    def from_int(cls, value: int) -> Optional["TrustLevel"]:
        try:
            return cls(value)
        except ValueError:
            return None


@dataclass(frozen=True)
class Authorization:
    policy: dict

    def __init__(self, policy_path: Path):
        with open(policy_path, encoding="utf-8") as f:
            policy = json.load(f)
        object.__setattr__(self, "policy", policy)

    def _level_policy(self, level: TrustLevel) -> dict:
        return self.policy["levels"][str(int(level))]

    def can_send(self, level: TrustLevel) -> bool:
        return self._level_policy(level)["can_send"]

    def can_receive(self, level: TrustLevel) -> bool:
        return self._level_policy(level)["can_receive"]

    def get_context_max(self, level: TrustLevel) -> str:
        return self._level_policy(level)["context_max"]

    def resolve_context_fields(self, context_level: str) -> list[str]:
        return self.policy["context_fields"].get(context_level, [])

    def can_request_exec(self, level: TrustLevel) -> bool:
        return self._level_policy(level)["can_request_exec"]

    def enforce_context(
        self, level: TrustLevel, requested: str
    ) -> tuple[bool, str, str]:
        """Check if `requested` context is allowed for `level`.

        Returns (ok, effective_context, message).
        """
        max_ctx = self.get_context_max(level)
        levels = ["none", "minimal", "full"]
        if requested not in levels:
            return False, max_ctx, f"unknown context level: {requested}"
        req_idx = levels.index(requested)
        max_idx = levels.index(max_ctx)
        if req_idx <= max_idx:
            return True, requested, ""
        return (
            False,
            max_ctx,
            f"Trust level {level.name} 上限为 {max_ctx}，{requested} 被拒绝，已降级为 {max_ctx}",
        )
