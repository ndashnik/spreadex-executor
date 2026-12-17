"""Shared ownership and shutdown order for executor processes."""
import asyncio
import signal
from contextlib import AsyncExitStack, asynccontextmanager

import asyncpg

from executor.command import finish_cleanup
from executor.observability import watch_event_loop


@asynccontextmanager
async def database_owner(dsn, *, expected_oid=None):
    from executor.common.database import get_postgres_statement_timeout_sec

    conn = await asyncpg.connect(dsn, command_timeout=get_postgres_statement_timeout_sec())
    try:
        if not await conn.fetchval("select pg_try_advisory_lock(hashtextextended('nda-executor-owner',0))"):
            raise RuntimeError("another executor owns this database")
        if expected_oid is not None:
            database_oid = await conn.fetchval("select oid from pg_database where datname=current_database()")
            if str(database_oid) != expected_oid:
                raise RuntimeError("the executor database was replaced before maintenance started")
        yield conn
    finally:
        await conn.close()


@asynccontextmanager
async def owned_database():
    from executor.common.database import close_postgres_pool, require_postgres_url, require_unprivileged_login

    await require_unprivileged_login("nda_executor")
    async with AsyncExitStack() as cleanup:
        conn = await cleanup.enter_async_context(database_owner(require_postgres_url()))
        if await conn.fetchval("show fsync") != "on" or await conn.fetchval("show full_page_writes") != "on":
            raise RuntimeError("executor requires PostgreSQL durable writes")
        stop = asyncio.Event()
        conn.add_termination_listener(lambda connection: stop.set())
        # Release the advisory lock only after the runtime pool has closed.
        cleanup.push_async_callback(close_postgres_pool)
        try:
            yield conn, stop
        finally:
            stop.set()


async def serve_guard(guard, server, conn, stop, *jobs):
    guard.dispatch_allowed = lambda: not stop.is_set() and not conn.is_closed()
    loop = asyncio.get_running_loop()
    signals, tasks = {}, []

    async def recover():
        # Startup tries to settle unresolved attempts regardless of their age.
        await guard.recover_unresolved_attempts(automatic=False)
        await asyncio.Future()

    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous = signal.getsignal(sig)
            loop.add_signal_handler(sig, stop.set)
            signals[sig] = previous
        for step in (server.bind, guard.expire_uncommitted_grants, guard.quarantine_unresolved_attempts, server.start):
            if not guard.dispatch_allowed():
                return
            await step()
        if not guard.dispatch_allowed():
            return
        stopping = asyncio.create_task(stop.wait())
        tasks.append(stopping)
        for job in (recover, watch_event_loop, *jobs):
            tasks.append(asyncio.create_task(job()))
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done - {stopping}:
            task.result()
            if not stop.is_set():
                raise RuntimeError("executor component stopped")
    finally:
        stop.set()
        try:
            for task in tasks:
                task.cancel()
            try:
                await finish_cleanup(server.close())
            finally:
                await finish_cleanup(asyncio.gather(*tasks, return_exceptions=True))
        finally:
            for sig, handler in signals.items():
                loop.remove_signal_handler(sig)
                signal.signal(sig, handler)
