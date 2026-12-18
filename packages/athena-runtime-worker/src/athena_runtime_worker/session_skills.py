"""Provider-context projections from the canonical session-skill catalog."""

from __future__ import annotations

import json
from dataclasses import dataclass
from importlib.resources import files
from typing import Any

from .context_projection import compact_skill_catalog as _compact_skill_catalog
from .context_projection import injected_skill_bundle as _injected_skill_bundle


@dataclass(frozen=True)
class SessionSkill:
    skill_id: str
    name: str
    description: str
    when_to_use: str
    visibility: str
    capabilities: tuple[str, ...]
    content: str


def _load_catalog() -> tuple[SessionSkill, ...]:
    payload: Any = json.loads(
        files(__package__).joinpath("session_skills.json").read_text(encoding="utf-8")
    )
    if not isinstance(payload, dict) or set(payload) != {"skills"}:
        raise RuntimeError("invalid session-skill catalog")
    raw_skills = payload["skills"]
    if not isinstance(raw_skills, list) or not raw_skills:
        raise RuntimeError("session-skill catalog must contain skills")

    skills: list[SessionSkill] = []
    seen: set[str] = set()
    for raw in raw_skills:
        if not isinstance(raw, dict):
            raise RuntimeError("session-skill entries must be objects")
        raw_capabilities = raw.get("capabilities")
        if not isinstance(raw_capabilities, list):
            raise RuntimeError("session skill capabilities must be an array")
        skill = SessionSkill(**{**raw, "capabilities": tuple(raw_capabilities)})
        if (
            not skill.skill_id.strip()
            or skill.skill_id in seen
            or skill.visibility not in {"injected", "discoverable"}
            or not skill.capabilities
            or len(skill.capabilities) != len(set(skill.capabilities))
            or not skill.content.strip()
        ):
            raise RuntimeError(f"invalid session skill: {skill.skill_id!r}")
        seen.add(skill.skill_id)
        skills.append(skill)
    return tuple(skills)


_SKILLS = _load_catalog()
_BY_ID = {skill.skill_id: skill for skill in _SKILLS}


def injected_skill_bundle() -> str:
    return _injected_skill_bundle(_SKILLS)


def discoverable_skills() -> tuple[SessionSkill, ...]:
    return tuple(skill for skill in _SKILLS if skill.visibility == "discoverable")


def get_discoverable_skill(skill_id: str) -> SessionSkill | None:
    skill = _BY_ID.get(skill_id.strip())
    return skill if skill is not None and skill.visibility == "discoverable" else None


def compact_skill_catalog() -> str:
    return _compact_skill_catalog(_SKILLS)
