"""Migrate only the executor's own database."""
import os
from pathlib import Path

from executor.common.migrations import apply_migrations as _apply


async def apply_migrations(*, dsn=None, upto=None, connection=None):
    return await _apply(directory=Path(os.environ.get("EXECUTOR_MIGRATIONS_DIR") or Path(__file__).with_name("migrations")), dsn=dsn,
                        upto=upto, connection=connection, strict_history=True)
