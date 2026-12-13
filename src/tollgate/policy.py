"""Which tools may each agent see and call?"""

from __future__ import annotations

from fnmatch import fnmatchcase
from typing import Any


class Policy:
    def __init__(self, allow: dict[str, list[str]]):
        """`allow` maps agent id -> name patterns, e.g. {"support-bot": ["orders__*"]}.

        An agent that is not listed may use nothing (deny by default).
        """
        self._allow = allow

    def is_allowed(self, agent: str, tool: str) -> bool:
        # fnmatchcase, not fnmatch: fnmatch ignores case on Windows, which
        # would let "Payments__X" match a rule written for "payments__X".
        return any(fnmatchcase(tool, pattern) for pattern in self._allow.get(agent, []))

    def filter_tools(self, agent: str, tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [t for t in tools if self.is_allowed(agent, t["name"])]
