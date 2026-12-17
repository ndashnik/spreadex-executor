from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable
from typing import Any

from executor.common.environment import get_env_str


def require_postgres_url() -> str:
    url = str(get_env_str("DATABASE_URL", "")).strip()
    if not url:
        raise RuntimeError("DATABASE_URL is not configured")
    return url

def get_postgres_statement_timeout_sec(default: float = 30.0) -> float:
    raw_value = str(os.environ.get("POSTGRES_STATEMENT_TIMEOUT_SEC", default)).strip()
    try:
        return max(float(raw_value), 1.0)
    except Exception:
        return float(default)

def get_postgres_pool_limits(
    *,
    min_size_default: int = 1,
    max_size_default: int = 5,
) -> tuple[int, int]:
    try:
        min_size = max(int(os.environ.get("POSTGRES_POOL_MIN_SIZE", min_size_default)), 1)
    except Exception:
        min_size = min_size_default

    try:
        max_size = max(int(os.environ.get("POSTGRES_POOL_MAX_SIZE", max_size_default)), min_size)
    except Exception:
        max_size = max(max_size_default, min_size)

    return min_size, max_size

_ConnectionHook = Callable[[Any], Awaitable[None]] | None
_pool: Any | None = None
_pool_hooks: tuple[_ConnectionHook, _ConnectionHook] = (None, None)
_pool_lock = asyncio.Lock()


def _require_asyncpg() -> Any:
    try:
        import asyncpg
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "asyncpg is not installed. Install dependencies from requirements.txt before using Postgres features."
        ) from exc
    return asyncpg


async def create_postgres_pool(*, init: _ConnectionHook = None, reset: _ConnectionHook = None) -> Any:
    """The process pool. `init` and `reset` are asyncpg's connection hooks;
    without `reset` a released connection gets asyncpg's full session reset."""
    global _pool, _pool_hooks

    hooks = (init, reset)
    if _pool is not None:
        if hooks != (None, None) and hooks != _pool_hooks:
            raise RuntimeError("PostgreSQL pool already uses other connection hooks")
        return _pool

    async with _pool_lock:
        if _pool is not None:
            if hooks != (None, None) and hooks != _pool_hooks:
                raise RuntimeError("PostgreSQL pool already uses other connection hooks")
            return _pool

        asyncpg = _require_asyncpg()
        min_size, max_size = get_postgres_pool_limits()
        startup_tasks = set()

        async def connect(*args, **kwargs):
            if candidate.is_closing():
                raise RuntimeError("PostgreSQL pool is closed")
            if startup_tasks is not None:
                startup_tasks.add(asyncio.current_task())
            return await asyncpg.connect(*args, **kwargs)

        candidate = asyncpg.create_pool(
            dsn=require_postgres_url(),
            min_size=min_size,
            max_size=max_size,
            command_timeout=get_postgres_statement_timeout_sec(),
            server_settings={"synchronous_commit": "on"},
            connect=connect,
            init=init,
            reset=reset,
        )
        try:
            await candidate
        except BaseException:
            # asyncpg may leave sibling connect/init tasks running after a
            # failed gather. Fence late connections, then settle those tasks.
            candidate.terminate()
            pending = startup_tasks - {asyncio.current_task()}
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            raise
        startup_tasks = None
        _pool = candidate
        _pool_hooks = hooks
        return _pool


async def get_postgres_pool() -> Any:
    return await create_postgres_pool()


async def close_postgres_pool() -> None:
    global _pool, _pool_hooks

    async with _pool_lock:
        if _pool is None:
            return
        pool = _pool
        _pool = None
        _pool_hooks = (None, None)
        await pool.close()


async def require_unprivileged_login(expected_role: str) -> None:
    """Refuse to run a service whose DATABASE_URL logs in above the zone grants.

    Service grants bind ordinary logins only. A superuser, a role that may create
    roles or databases, replicate or bypass row security, or a member of a table owner reads
    and writes everything regardless of them. Migrations connect as the owner on their own
    path; a runtime pointed at such a login is a configuration error, and not starting is the
    only answer that keeps the grants meaningful. Each runtime login must inherit
    exactly the configured service group, including indirect memberships.
    """
    asyncpg = _require_asyncpg()
    conn = await asyncpg.connect(dsn=require_postgres_url(), command_timeout=get_postgres_statement_timeout_sec())
    try:
        row = await conn.fetchrow(
            """
            select
              r.rolname,
              r.rolsuper or r.rolcreaterole or r.rolcreatedb or r.rolreplication or r.rolbypassrls as privileged,
              exists (
                select 1
                from pg_shdepend dependency
                where dependency.classid = 'pg_class'::regclass
                  and dependency.deptype = 'o' and dependency.dbid <> 0
                  and pg_has_role(r.oid, dependency.refobjid, 'MEMBER')
              ) as owns_tables,
              (current_user = session_user
                and pg_has_role(r.oid, $1::name, 'USAGE')
                and not exists (
                  select from pg_roles other
                  where other.oid <> r.oid and other.rolname <> $1
                    and pg_has_role(r.oid, other.oid, 'MEMBER')
                )
              ) as correct_group
            from pg_roles r
            where r.rolname = current_user
            """,
            expected_role,
        )
    finally:
        await conn.close()
    if row["privileged"] or row["owns_tables"]:
        raise RuntimeError(
            f"DATABASE_URL logs in as {row['rolname']}, which bypasses the service grants; "
            "use the service's runtime login"
        )
    if not row["correct_group"]:
        raise RuntimeError(f"DATABASE_URL must use a login inheriting only {expected_role}")
