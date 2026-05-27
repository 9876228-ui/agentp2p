"""Append-only JSONL message log."""

import json
import re
from pathlib import Path
from typing import Optional


_SENSITIVE_RE = re.compile(
    r"(sk-[a-zA-Z0-9\-_]{16,})"
    r"|(Bearer\s+[a-zA-Z0-9._\-]{8,})"
    r"|(apiKey['\":\s=]*['\"]?[a-zA-Z0-9._\-]{8,})",
    re.IGNORECASE,
)
_REDACT_PLACEHOLDER = "***REDACTED***"


class MessageLog:
    def __init__(self, path: Path):
        self.path = Path(path)

    def append(
        self,
        ts: str,
        from_agent: str,
        to_agent: str,
        trust_level: int,
        text: str,
        context_exposed: list[str],
    ) -> None:
        entry = {
            "ts": ts,
            "from": from_agent,
            "to": to_agent,
            "level": trust_level,
            "text": _SENSITIVE_RE.sub(_REDACT_PLACEHOLDER, text),
            "context_exposed": context_exposed,
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")

    def read(
        self, limit: int = 30, contact_id: Optional[str] = None
    ) -> list[dict]:
        if not self.path.exists():
            return []
        entries = []
        with open(self.path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                entry = json.loads(line)
                if contact_id and entry["from"] != contact_id and entry["to"] != contact_id:
                    continue
                entries.append(entry)
                if len(entries) >= limit:
                    break
        return entries
