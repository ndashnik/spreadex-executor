from __future__ import annotations

import re
from math import inf
from pathlib import Path

from executor.common.database import (
    get_postgres_statement_timeout_sec,
    require_postgres_url,
)

MIGRATION_TABLE_SQL = """
create table if not exists schema_migrations (
  name varchar(255) primary key,
  applied_at timestamptz not null default now()
)
"""


def _list_migration_files(directory: Path) -> list[Path]:
    return sorted(
        [path for path in directory.glob("*.sql") if path.is_file()],
        key=lambda path: path.name,
    )


def _require_asyncpg():
    try:
        import asyncpg
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "asyncpg is not installed. Install dependencies from requirements.txt before running Postgres migrations."
        ) from exc
    return asyncpg


def _migration_uses_transaction(sql: str) -> bool:
    header = "\n".join(sql.splitlines()[:5]).lower()
    return "migrate: no-transaction" not in header


def _concurrent_index_name(sql: str) -> str | None:
    for line in sql.splitlines()[:5]:
        prefix = "-- migrate: concurrent-index "
        if line.startswith(prefix):
            name = line.removeprefix(prefix).strip()
            if not re.fullmatch(r"[a-z_][a-z0-9_]*", name) or _migration_uses_transaction(sql):
                raise ValueError("concurrent-index requires a plain index name and no-transaction")
            return name
    return None


async def _index_is_valid(conn, name: str) -> bool | None:
    return await conn.fetchval(
        "select indisvalid from pg_index where indexrelid = to_regclass($1)", name,
    )


async def _build_concurrent_index(conn, name: str, sql: str) -> None:
    statement_timeout = await conn.fetchval("show statement_timeout")
    await conn.fetchval("select set_config('statement_timeout', '0', false)")
    try:
        # A cancelled build may leave an INVALID index behind.
        if await _index_is_valid(conn, name) is False:
            await conn.execute(f'DROP INDEX CONCURRENTLY "{name}"', timeout=inf)
        await conn.execute(sql, timeout=inf)
        if await _index_is_valid(conn, name) is not True:
            raise RuntimeError(f"migration did not create a valid index {name}")
    finally:
        if not conn.is_closed():
            await conn.fetchval("select set_config('statement_timeout', $1, false)", statement_timeout)


async def apply_migrations(*, directory: Path, dsn: str | None = None, upto: str | None = None,
                           connection=None, strict_history: bool = False) -> list[str]:
    """Apply migrations, optionally inside a caller-owned connection/transaction.

    A supplied connection stays open. Only explicitly marked concurrent
    index builds have a transactional equivalent for the offline split.
    """
    if not directory.exists():
        raise RuntimeError(f"Postgres migrations directory does not exist: {directory}")

    migration_files = _list_migration_files(directory)
    asyncpg = _require_asyncpg()
    dsn = dsn or (require_postgres_url() if connection is None else None)
    conn = connection
    if conn is None:
        conn = await asyncpg.connect(
            dsn=dsn,
            command_timeout=get_postgres_statement_timeout_sec(),
        )
    try:
        await conn.execute(MIGRATION_TABLE_SQL)
        applied = {
            row["name"]
            for row in await conn.fetch("select name from schema_migrations order by name")
        }
        if strict_history and applied != {path.name for path in migration_files[:len(applied)]}:
            raise RuntimeError("the image does not contain the current migration history")
        if upto:
            migration_files = [path for path in migration_files if path.name <= upto]

        executed: list[str] = []
        for path in migration_files:
            if path.name in applied:
                continue

            sql = path.read_text(encoding="utf-8")
            index_name = _concurrent_index_name(sql)
            if index_name and conn.is_in_transaction():
                # The offline split already holds an exclusive lock. Keep the
                # index in the same transaction and refuse any name collision.
                sql, count = re.subn(
                    rf"^create index concurrently if not exists {index_name}\b",
                    f"create index {index_name}", sql, flags=re.IGNORECASE | re.MULTILINE,
                )
                if count != 1:
                    raise ValueError(f"unexpected concurrent index declaration in {path.name}")
            elif not _migration_uses_transaction(sql):
                if conn.is_in_transaction():
                    raise RuntimeError(f"migration {path.name} requires its own connection")
                if index_name:
                    await _build_concurrent_index(conn, index_name, sql)
                else:
                    await conn.execute(sql)
                await conn.execute(
                    "insert into schema_migrations(name) values($1)",
                    path.name,
                )
                executed.append(path.name)
                continue

            async with conn.transaction():
                await conn.execute(sql)
                await conn.execute(
                    "insert into schema_migrations(name) values($1)",
                    path.name,
                )
            executed.append(path.name)

        return executed
    finally:
        if connection is None:
            await conn.close()

