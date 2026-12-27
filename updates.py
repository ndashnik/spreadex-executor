"""A release announcement is advisory. Only the signed installer can update a VPS."""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

VERSION_PATTERN = r"(?:0|[1-9][0-9]{0,8})(?:\.(?:0|[1-9][0-9]{0,8})){2}"
MAX_DESCRIPTION = 400


def release_version(text: str) -> tuple[int, ...]:
    if not isinstance(text, str) or not re.fullmatch(VERSION_PATTERN, text):
        raise ValueError("expected a stable release version")
    return tuple(map(int, text.split(".")))


def release_description(text: str) -> str:
    if not isinstance(text, str) or len(text) > MAX_DESCRIPTION or not text.isprintable():
        raise ValueError("expected a short plain-text description")
    return text


def recorded_version(path: Path) -> str | None:
    """An empty, missing or damaged local marker cannot confirm a release."""
    try:
        text = path.read_text(encoding="ascii").strip()
    except (FileNotFoundError, UnicodeDecodeError):
        return None
    return text if re.fullmatch(VERSION_PATTERN, text) else None


@dataclass(frozen=True, slots=True)
class UpdateNotice:
    version: str
    install_since: str | None = None
    description: str = ""

    def __post_init__(self):
        target = release_version(self.version)
        if self.install_since is not None and release_version(self.install_since) > target:
            raise ValueError("installer is newer than the release")
        release_description(self.description)

    def steps(self, installed: str, installer: str | None, *, automatic: bool, official: bool) -> tuple[bool, bool]:
        """Defer the Install prompt until the automatic image update has actually finished."""
        # A signed image may precede publication of its matching Install command.
        if release_version(installed) > release_version(self.version):
            return False, False
        update = installed != self.version
        if update and automatic:
            return False, False
        install = (official and self.install_since is not None
                   and (not installer or release_version(installer) < release_version(self.install_since)))
        return update, install
