"""Agent settings, read from environment variables / the repo-root .env file.

Everything configurable lives here so the rest of the agent never touches
os.environ directly (easy to see, easy to override in tests).
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")


def _bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    model: str
    auto_remediate: bool
    issues_dir: Path
    db_path: Path         # SQLite diagnosis history
    max_tool_rounds: int  # safety cap on the agent loop per failed run

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            model=os.environ.get("ANTHROPIC_MODEL", "claude-haiku-5-5"),
            auto_remediate=_bool("AUTO_REMEDIATE", False),
            issues_dir=(REPO_ROOT / os.environ.get("ISSUES_DIR", "issues")).resolve(),
            db_path=(REPO_ROOT / os.environ.get("DIAGNOSES_DB", "diagnoses.db")).resolve(),
            max_tool_rounds=int(os.environ.get("MAX_TOOL_ROUNDS", "10")),
        )
