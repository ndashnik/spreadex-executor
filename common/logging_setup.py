"""Process-wide logging configuration, shared by every long-lived entrypoint.

Entrypoints configure logging and library modules call getLogger(). Handlers
attached to a named logger can bypass the root configuration.

Application logs use the root logger and go to stdout. The container log driver
captures both stdout and stderr.

Call this BEFORE the process reads any configuration, and after it has loaded
the .env file -- a level that arrives via .env is invisible to a helper that
ran first.
"""

from __future__ import annotations

import logging
import os
import sys

DEFAULT_LOG_LEVEL = "info"
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_configured_level: str | None = None


def resolve_log_level(level_env: str | None = None, *, default_env: str | None = None) -> str:
    """Use the named service level, then an optional installation default."""
    for name in (level_env, default_env):
        value = os.environ.get(name, "").strip().lower() if name else ""
        if value and isinstance(getattr(logging, value.upper(), None), int):
            return value
    return DEFAULT_LOG_LEVEL


def configure_logging(level_env: str | None = None, *, default_env: str | None = None) -> str:
    """Configure root logging for this process and return the level in effect.

    Idempotent: the first call wins, so an entrypoint reached through another
    entrypoint does not get its level silently overwritten. Later calls return
    the level actually on the root logger, not what they would have chosen --
    a return value that disagreed with the configuration would be a lie a
    caller could act on. force=True replaces handlers installed implicitly (a
    bare logging.warning() during import auto-configures root and would
    otherwise make basicConfig a no-op).
    """
    global _configured_level

    if _configured_level is not None:
        return _configured_level

    resolved = resolve_log_level(level_env, default_env=default_env)
    logging.basicConfig(
        level=getattr(logging, resolved.upper(), logging.INFO),
        format=LOG_FORMAT,
        datefmt=LOG_DATE_FORMAT,
        stream=sys.stdout,
        force=True,
    )
    _configured_level = resolved
    return resolved
