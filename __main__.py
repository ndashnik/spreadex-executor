"""Standalone service and local operator commands."""
from __future__ import annotations

import argparse
import asyncio
import getpass
import hashlib
import ipaddress
import json
import os
import secrets
import signal
import ssl
import sys
import warnings
from contextlib import AsyncExitStack, contextmanager
from functools import partial
from pathlib import Path

from executor.common.environment import load_executor_env
from executor.common.private_file import open_private_file, publish_private_file
from executor.models import exchange_name


async def initialize(args):
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import (
        Encoding,
        NoEncryption,
        PrivateFormat,
        PublicFormat,
    )

    from executor.config import load_guard_settings
    from executor.crypto import KeyRing, generate_private_key
    from executor.migrate import apply_migrations
    from executor.runtime import database_owner
    from executor.store import GuardStore
    settings = load_guard_settings()
    dsn = os.environ["EXECUTOR_MIGRATION_DSN"]
    pairing = secrets.token_urlsafe(24)
    pairing_hash = hashlib.sha256(pairing.encode()).hexdigest()
    store = GuardStore()
    directory = settings.key_directory
    async with database_owner(dsn, expected_oid=os.environ.get("EXECUTOR_MIGRATION_DATABASE_OID")) as conn:
        await apply_migrations(dsn=dsn, connection=conn)
        existing = await store.owner_state(connection=conn)
        if existing is not None:
            if existing["user_id"] != args.owner:
                raise RuntimeError("this executor belongs to another owner")
            if not await store.renew_owner_pairing(connection=conn, user_id=args.owner, pairing_hash=pairing_hash):
                return
        else:
            from executor.connection import load_identity
            from executor.crypto import _validate_key_directory
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            _validate_key_directory(directory)
            if not list(directory.glob("*.key")):
                generate_private_key(directory / "credentials.key")
            KeyRing.load(directory, settings.active_key_id)
            identity = directory / "identity.pem"
            if identity.exists():
                key = load_identity(identity)
            else:
                key = Ed25519PrivateKey.generate()
                publish_private_file(identity, key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()))
            public = directory / "identity.pub"
            with public.open("w") as file:
                file.write(key.public_key().public_bytes(Encoding.PEM,PublicFormat.SubjectPublicKeyInfo).decode())
                file.flush()
                os.fsync(file.fileno())
            descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            await store.initialize_owner(connection=conn, user_id=args.owner,
                pairing_hash=pairing_hash, direct_ip=ipaddress.IPv4Address(args.direct_ip))
    print(pairing)


async def check_recoverable_markets(store, conn, owner_id):
    from executor.quotes import QuoteFeed

    unsupported = await store.recoverable_markets(owner_id, connection=conn) - QuoteFeed.supported
    if unsupported:
        markets = ", ".join(sorted(f"{exchange}/{market}" for exchange, market in unsupported))
        raise RuntimeError(
            f"unfinished journal requires unavailable markets: {markets}. "
            "Use the previous release to close positions and reconcile orders before upgrading."
        )


def connection_settings(settings, owner_id):
    from executor.connection import load_identity, public_identity

    return dict(
        url=os.environ["EXECUTOR_ENGINE_URL"], owner_id=owner_id,
        key=load_identity(settings.key_directory / "identity.pem"),
        peer_key=public_identity(Path(os.environ["EXECUTOR_ENGINE_PUBLIC_KEY"])),
        timeout=settings.request_timeout_sec,
        frame_ttl=float(os.environ.get("EXECUTOR_COMMAND_TTL_SEC", "5")),
        ssl_context=ssl.create_default_context(cafile=os.environ["EXECUTOR_ENGINE_CA_FILE"])
            if os.environ.get("EXECUTOR_ENGINE_CA_FILE") else None,
    )


async def run():
    update_marker = os.environ.get("EXECUTOR_UPDATE_MARKER")
    if update_marker and Path(update_marker).exists():
        raise RuntimeError("executor update is incomplete; use manage.sh update or manage.sh restore")

    from executor.adapters.egress import assert_no_env_proxy
    from executor.bot import OwnerBot
    from executor.common.database import create_postgres_pool
    from executor.config import load_guard_settings
    from executor.connection import run_outbound
    from executor.crypto import KeyRing
    from executor.observability import freeze_startup_heap
    from executor.owner import OwnerControl
    from executor.quotes import QuoteFeed
    from executor.runtime import owned_database, serve_guard
    from executor.server import GuardSocketServer
    from executor.service import ExecutionGuard
    from executor.settings import load_settings
    from executor.store import GuardStore
    assert_no_env_proxy()
    freeze_startup_heap()
    settings = load_guard_settings()
    async with owned_database() as (conn, stop), AsyncExitStack() as cleanup:
        store = GuardStore(require_withdrawal_isolation=True, reverify_max_age_sec=settings.reverify_max_age_sec)
        row = await store.owner_state(connection=conn)
        if row is None:
            raise RuntimeError("initialize the executor owner first")
        owner_id = row["user_id"]
        await check_recoverable_markets(store, conn, owner_id)
        await create_postgres_pool(init=GuardStore.prepare_connection, reset=GuardStore.release_connection)
        exchange_settings = load_settings()
        quotes = QuoteFeed(exchange_settings, max_age_ms=float(os.environ.get("EXECUTOR_QUOTE_MAX_AGE_MS", "5000")))
        guard = ExecutionGuard(settings=exchange_settings, guard_settings=settings,
            store=store,
            keyring=KeyRing.load(settings.key_directory, settings.active_key_id),
            market_reader=quotes, catalogs=quotes.catalogs, verify_instruments=True)
        cleanup.push_async_callback(guard.close)
        owner = OwnerControl(guard, owner_id=owner_id, engine_enabled=row["engine_enabled"])

        async def maintenance():
            while True:
                await guard.expire_uncommitted_grants()
                # This read also checks the connection that holds the ownership lock.
                await guard.refresh_owner_quotes(owner_id, connection=conn)
                await asyncio.sleep(1)

        # Compose explicitly sets an empty flag for source builds. An image alone
        # cannot identify the host's update command when the flag is missing.
        updates = {"1": True, "": False}.get(os.environ.get("EXECUTOR_RELEASE_UPDATES"))
        bot = OwnerBot(owner, os.environ["EXECUTOR_TELEGRAM_TOKEN"], release_updates=updates)
        owner.send_placement_code = bot.send_placement_code
        owner.send_leverage_request = bot.send_leverage_request

        # Read configuration before starting components. A failed key/CA load
        # must not leave a partially constructed list of unowned tasks.
        connection = dict(**connection_settings(settings, owner_id), handler=owner.remote,
            on_connect=owner.on_connect, on_disconnect=owner.on_disconnect,
            stop=stop, enabled=owner.engine_enabled, on_connection_error=owner.on_connection_error)
        await guard.router.assign(owner_id)
        jobs = [maintenance, bot.run, partial(run_outbound, **connection)]
        server = GuardSocketServer(settings.control_socket, owner.local)
        if os.environ.get("EXECUTOR_PILOT_METRICS") == "1":
            from executor import telemetry
            sample = cleanup.enter_context(telemetry.collect())
            jobs.append(partial(telemetry.report, owner, sample, quotes))
        await serve_guard(guard, server, conn, stop, *jobs)


async def operator(args):
    from executor.client import GuardRejectedError, GuardUnavailableError, UnixGuardClient
    from executor.config import load_guard_settings
    settings = load_guard_settings()
    if args.action == "update-check":
        import asyncpg
        from executor.connection import probe_connection
        from executor.protocol import GuardProtocolError
        from executor.store import GuardStore

        conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=settings.request_timeout_sec)
        try:
            async with conn.transaction(readonly=True):
                row = await conn.fetchrow("select user_id, engine_enabled from executor_owner where singleton")
                if row is None:
                    raise RuntimeError("initialize the executor owner first")
                await check_recoverable_markets(GuardStore(), conn, row["user_id"])
        finally:
            await conn.close()
        if row["engine_enabled"]:
            try:
                await probe_connection(**connection_settings(settings, row["user_id"]))
            except GuardProtocolError as exc:
                if exc.code in {"update_required", "server_protocol_older"}:
                    raise SystemExit(str(exc)) from None
                raise
        return
    if args.action == "migrate":
        from executor.migrate import apply_migrations
        from executor.runtime import database_owner

        dsn = os.environ["EXECUTOR_MIGRATION_DSN"]
        async with database_owner(dsn, expected_oid=os.environ.get("EXECUTOR_MIGRATION_DATABASE_OID")) as conn:
            applied = await apply_migrations(dsn=dsn, connection=conn)
        for name in applied:
            print("Applied:", name)
        return
    if args.action == "key-check":
        from executor.crypto import KeyRing
        KeyRing.load(settings.key_directory, settings.active_key_id)
        print("Guard key check: ok")
        return
    if args.action == "keygen":
        from executor.crypto import generate_private_key
        print(generate_private_key(Path(args.file)))
        return
    # The service records each request. Keep the terminal for operator messages.
    client = UnixGuardClient(settings.control_socket, settings.request_timeout_sec, record_timings=False)
    if args.action == "health":
        if await client.call("health") != dict(status="ok"):
            raise RuntimeError("executor is not ready")
        if args.connected and not (await client.call("status"))["connected"]:
            raise RuntimeError("executor has not connected to Spreadex")
        return
    if args.action in ("enable", "disable"):
        enabled = args.action == "enable"
        try:
            state = await client.call("set_engine_enabled", {"enabled": enabled})
        except (GuardRejectedError, GuardUnavailableError, asyncio.CancelledError):
            raise SystemExit("Could not confirm the change. Check Executor on the VPS and verify access in /menu.") from None
        if state.get("engineEnabled") is not enabled:
            raise SystemExit("Could not confirm the change. Check access in /menu.")
        if not enabled:
            print("Spreadex disabled. Open positions stay on the exchanges. Submitted orders may still execute.")
        elif state.get("connected"):
            print("Spreadex enabled and connected.")
        else:
            print("Spreadex enabled. Check the connection in your bot with /menu.")
        return
    if args.action in ("add-account", "rotate-account", "disconnect-account") or (
        args.action == "recheck-account" and (args.account is None or (sys.stdin.isatty() and sys.stdout.isatty()))
    ):
        await _account_command(client, settings, args)
        return
    account_methods = {"accounts":"list_accounts", "rename-account":"rename_account",
        "recheck-account":"recheck_account",
        "acknowledge-account":"acknowledge_account"}
    if args.action in account_methods:
        payload = {} if args.action == "accounts" else dict(accountId=args.account)
        if args.action == "rename-account":
            payload['label'] = args.label
        if args.action == "acknowledge-account":
            # Review identity comes from the shown account state, not a new
            # check that could silently acknowledge a different failure.
            payload['reviewedAt'] = args.reviewed_at
        print(json.dumps(await client.call(account_methods[args.action],payload),ensure_ascii=False))
        return
    if args.action == "reconcile-deal":
        method, payload = "reconcile_deal", dict(dealId=args.deal)
    else:
        method, payload = "status", {}
    print(json.dumps(await client.call(method, payload), ensure_ascii=False))


async def prepare_local_credentials(client, settings, values, prepare_method, account):
    from executor.crypto import KeyRing, credential_context

    keyring = KeyRing.load(settings.key_directory, settings.active_key_id)
    prepared = await client.call(prepare_method, account)
    context = prepared["context"]
    envelope = keyring.encrypt_json(values, credential_context(
        user_id=context["userId"], account_id=context["accountId"],
        credential_version_id=context["credentialVersionId"], exchange=context["exchange"],
    ))
    return dict(accountId=context["accountId"], credentialVersionId=context["credentialVersionId"], envelope=envelope)


_ACCOUNT_CHECK_MESSAGES = {
    "account_already_connected": "This exchange account is already connected.",
    "account_connect_unavailable": "Cannot connect to the exchange right now. Check your VPS connection and try again.",
    "account_has_open_positions": "Check that the new key covers all markets with active permissions, positions or pending orders.",
    "account_label_taken": "That account name is in use. Choose another name.",
    "account_read_permission_missing": "Enable account read access on the exchange and try again.",
    "api_wallet_unrecognized": "Check that the exchange has approved this API wallet.",
    "binance_alpha_session_expired": "Copy a fresh Binance Alpha browser request and try again.",
    "credential_check_failed": "Check the credentials, permissions and the exchange IP whitelist.",
    "input_invalid": "Check the account name and the required credential fields.",
    "not_found": "This account is no longer available. Run the command again to refresh the list.",
    "rate_limited": "The exchange check was rate limited. Wait a moment and try again.",
    "remote_account_changed": "Use credentials for the same exchange account.",
    "service_unavailable": "The account check is unavailable. Try again later.",
    "trading_permission_missing": "Enable trade access on the exchange and try again.",
    "withdrawal_permission_enabled": "Disable withdrawals on the exchange and try again.",
    "withdrawal_permission_unverified": "Executor could not verify that withdrawals are disabled. Check your key permissions on the exchange.",
}
_ACCOUNT_CHECK_UNKNOWN = (
    "Verification may still be running. Wait a moment, then check your accounts before trying again. "
    "From the installation directory, run\n"
    "  sudo docker compose exec executor spreadex-executor accounts"
)
_EXECUTOR_UNAVAILABLE = "Executor is unavailable. Check that it is running and try again."
_ACCOUNT_DISCONNECTED = (
    "Account disconnected. Credentials removed from the active database.\n"
    "Backups may still contain encrypted copies. Revoke the key or end the session on the exchange."
)


def _account_name(entry):
    # Escape control characters in user-provided labels on the terminal.
    name = f"{exchange_name(entry['exchange'])} · {entry['label']!r}"
    return name + " (disconnection pending)" if entry.get("disconnectRequested") else name


def _wizard_choice(entries, *, adding):
    print("Choose an exchange" if adding else "Choose an account")
    choices = {str(index): entry for index, entry in enumerate(entries, 1)}
    for index, entry in choices.items():
        name = exchange_name(entry["exchange"]) if adding else _account_name(entry)
        print(f"  {index}. {name}")
    if adding:
        print("Exchange missing? Check whether a newer Executor release supports it.")
    subject = "Exchange" if adding else "Account"
    while number := _wizard_input(f"{subject} number (Enter to exit): "):
        if number in choices:
            return choices[number]
        print("Enter a number from the list.")
    return None


def _account_check_error(exc):
    message = _ACCOUNT_CHECK_MESSAGES.get(exc.code, "Check the account settings on the exchange and try again.")
    if exc.code == "rate_limited" and exc.retry_after_seconds:
        message += f" Try again in {exc.retry_after_seconds:g} seconds."
    return message


async def _select_account(client, action, account_id):
    if account_id is None:
        entries = await client.call("list_accounts")
        if not entries:
            raise SystemExit("No exchange accounts. Run add-account first.")
    else:
        entries = await client.call("list_accounts", {"accountId": account_id})
        if len(entries) != 1 or entries[0]["id"] != account_id or entries[0]["state"] == "pending":
            raise SystemExit("No matching exchange account.")
    if action == "rotate-account":
        entries = [entry for entry in entries if entry["state"] in ("active", "needs_attention")]
        if not entries:
            raise SystemExit("No accounts available for credential replacement.")
    if account_id is None:
        return _wizard_choice(entries, adding=False)
    return entries[0]


async def _disconnect_account(client, entry):
    from executor.client import GuardRejectedError, GuardUnavailableError

    name = _account_name(entry)
    if entry.get("disconnectRequested"):
        print(f"{name}: waiting for outstanding orders. No new request sent.")
        return
    print(f"Disconnect {name} from Executor?")
    print("This stops management of BOTH legs of affected trades. Positions and orders stay on the exchanges.")
    if _wizard_input("Type yes to disconnect (Enter to cancel): ").lower() != "yes":
        print("Cancelled. Account unchanged.")
        return
    # A failure after the journal commits cannot be treated as a failed key check.
    unknown = "Disconnection not confirmed. Check the account list on this VPS and orders and positions on the exchanges."
    try:
        result = await client.call("disconnect_account", {"accountId": entry["id"]})
    except (GuardRejectedError, GuardUnavailableError, asyncio.CancelledError):
        raise SystemExit(unknown) from None
    if result.get("state") == "disconnected":
        print(_ACCOUNT_DISCONNECTED)
    elif result.get("disconnectRequested"):
        print("Disconnection pending. Credentials stay in the active database until outstanding orders are checked.")
    else:
        raise SystemExit(unknown)


async def _account_command(client, settings, args):
    from executor.client import GuardRejectedError, GuardUnavailableError

    path = getattr(args, "file", None)
    if path is None and (not sys.stdin.isatty() or (args.action == "disconnect-account" and not sys.stdout.isatty())):
        raise SystemExit("Open an interactive SSH session to manage exchange accounts.")
    try:
        if args.action == "add-account" and args.exchange is None:
            exchanges = (await client.call("describe"))["exchanges"]
            if not exchanges:
                raise SystemExit("This Executor has no supported exchanges.")
            while entry := _wizard_choice(exchanges, adding=True):
                result = await _submit_credentials(client, settings, entry["exchange"])
                _show_account_result(args.action, exchange_name(entry["exchange"]), result)
                if result["state"] != "active":
                    return
                try:
                    if _wizard_input("Add another exchange? [y/N]: ").lower() != "y":
                        return
                except EOFError:
                    return
            return

        if args.action == "add-account":
            exchange = args.exchange
            result = await _submit_credentials(client, settings, exchange, label=args.label, path=path)
        else:
            entry = await _select_account(client, args.action, args.account)
            if entry is None:
                return
            if args.action == "disconnect-account":
                await _disconnect_account(client, entry)
                return
            exchange = entry["exchange"]
            if args.account is not None and path is None:
                print(_account_name(entry))
            if args.action == "recheck-account":
                result = await _check_account(client, "recheck_account", {"accountId": entry["id"]})
            else:
                result = await _submit_credentials(client, settings, exchange, account_id=entry["id"], path=path)
        if path is None:
            _show_account_result(args.action, exchange_name(exchange), result)
        else:
            output = dict(accountId=result["id"], state=result["state"])
            if issue := result.get("issueCode"):
                output["issueCode"] = issue
            print(json.dumps(output))
    except GuardRejectedError as exc:
        raise SystemExit(_account_check_error(exc)) from None
    except GuardUnavailableError:
        raise SystemExit(_EXECUTOR_UNAVAILABLE) from None
    except (asyncio.CancelledError, KeyboardInterrupt):
        print("\nSetup cancelled.", file=sys.stderr)
        raise SystemExit(130) from None
    except EOFError:
        print("\nSetup cancelled.", file=sys.stderr)


def _show_account_result(action, name, result):
    from executor.adapters.credentials import API_KEY

    if result["state"] == "disconnected":
        print(_ACCOUNT_DISCONNECTED)
        return
    if action == "rotate-account":
        print(f"{name} credentials updated.")
        print("If you replaced a key or session, revoke the old one on the exchange.")
    elif action == "recheck-account":
        print(f"{name} account checked.")
    elif result["state"] == "active":
        print(f"{name} account connected.")
    else:
        print(f"{name} account saved.")

    if result.get("disconnectRequested"):
        print("Disconnection is pending.")
    if result.get("issueCode") == "execution_recovery_required":
        if action == "recheck-account":
            print("Some orders are still unresolved. Check their status on the exchange.")
        else:
            print("Orders still need reconciliation. Wait a moment, then run recheck-account.")
    elif result["state"] == "closing_only":
        print("This account can only close positions.")
    elif result["state"] != "active" or result.get("issueCode") or result.get("verificationIssue"):
        print("Check the account status before trading.")
    verification = result.get("verification") or {}
    if verification.get("credentialType") == API_KEY and verification.get("withdrawalDisabled") is None:
        print("Withdrawal permissions unknown. Check that withdrawals are disabled on the exchange.")


def _account_label(value):
    from executor.protocol import ACCOUNT_LABEL_MAX_LENGTH, GuardProtocolError, require_account_label

    try:
        return require_account_label(value)
    except GuardProtocolError:
        raise argparse.ArgumentTypeError(
            f"Invalid account name. Use 1 to {ACCOUNT_LABEL_MAX_LENGTH} printable characters."
        ) from None


def _read_credentials_file(exchange, path):
    from executor.adapters.credentials import credential_spec

    try:
        with open_private_file(Path(path)) as file:
            payload = json.load(file)
    except (ValueError, RecursionError):
        raise SystemExit("Invalid credential file. Use UTF-8 JSON.") from None
    except (OSError, RuntimeError):
        raise SystemExit("Cannot read the credential file. Check its path, owner and private permissions.") from None
    try:
        return credential_spec(exchange).normalize(payload).values
    except ValueError as exc:
        raise SystemExit(f"Invalid credential file. {exc}") from None


async def _submit_credentials(client, settings, exchange, *, account_id=None, label=None, path=None):
    from executor.client import GuardRejectedError

    prompt_label = account_id is None and label is None
    label = label or exchange_name(exchange)
    while True:
        if prompt_label:
            try:
                label = _account_label(_wizard_input(f"Account name (visible) [{label}]: ") or label)
            except argparse.ArgumentTypeError as exc:
                print(f"{exc} Retype it or press Enter to use the suggested name.", file=sys.stderr)
                continue
        if account_id is None:
            method, account = "prepare_account", {"exchange": exchange, "label": label}
        else:
            method, account = "prepare_rotation", {"accountId": account_id}
        try:
            values = prompt_credentials(exchange) if path is None else _read_credentials_file(exchange, path)
        except ValueError as exc:
            print(exc, file=sys.stderr)
        except RuntimeError:
            raise SystemExit("This terminal cannot hide credentials. Open a different SSH terminal and try again.") from None
        else:
            try:
                try:
                    submission = await prepare_local_credentials(client, settings, values, method, account)
                finally:
                    del values
                return await _check_account(client, "submit_credentials", submission, interactive=path is None)
            except GuardRejectedError as exc:
                if exc.code == "service_unavailable":
                    raise SystemExit("Could not prepare the account. Credentials were not submitted. Try again later.") from None
                if path is not None or exc.code == "not_found" or (exc.code == "account_label_taken" and not prompt_label):
                    raise
                print(_account_check_error(exc), file=sys.stderr)
        if _wizard_input("Try again? [y/N]: ").lower() != "y":
            raise SystemExit(1)


async def _check_account(client, method, payload, *, interactive=True):
    from executor.client import GuardRejectedError, GuardUnavailableError

    if interactive:
        print("Checking the account with the exchange…", flush=True)
    waited = False
    while True:
        try:
            return await client.call(method, payload)
        except GuardRejectedError as exc:
            if method == "submit_credentials" and exc.code == "service_unavailable":
                raise SystemExit(_ACCOUNT_CHECK_UNKNOWN) from None
            delay = exc.retry_after_seconds
            # Only a local cooldown is known to precede all exchange work.
            if not interactive or waited or exc.code != "rate_limited" or not delay or exc.exchange or exc.account_id:
                raise
            waited = True
            print(f"Waiting {delay:g} seconds before checking this account…", flush=True)
            await asyncio.sleep(delay)
        except GuardUnavailableError as exc:
            if exc.request_may_have_reached:
                raise SystemExit(_ACCOUNT_CHECK_UNKNOWN) from None
            raise
        except asyncio.CancelledError:
            raise SystemExit(_ACCOUNT_CHECK_UNKNOWN) from None


def _read_multiline_secret(label: str, max_length: int) -> str:
    import termios
    import tty

    fd = sys.stdin.fileno()
    previous = termios.tcgetattr(fd)
    lines, length = [], 0
    at_line_start = True
    try:
        # Disable echo and the canonical line limit. Copied cookie headers can
        # be longer than a terminal's canonical input buffer.
        tty.setcbreak(fd, termios.TCSAFLUSH)
        print(f"{label} (hidden): paste, then press Enter on an empty line.", file=sys.stderr, flush=True)
        # Keep echo off until the end of the paste, even after hitting the size limit.
        while chunk := sys.stdin.readline(max_length + 2):
            if at_line_start and chunk == "\n":
                break
            at_line_start = chunk.endswith("\n")
            length += len(chunk)
            if length <= max_length + 1:
                lines.append(chunk)
        if length > max_length + 1:
            raise ValueError(f"credential field {label} is too long")
    finally:
        termios.tcsetattr(fd, termios.TCSAFLUSH, previous)
        print(file=sys.stderr)
    return "".join(lines).strip()


@contextmanager
def _prompt_interrupt():
    # While reading the terminal, the event loop cannot act on cancellation.
    interrupt_handler = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, interrupt_handler)


def _wizard_input(prompt):
    with _prompt_interrupt():
        while True:
            try:
                return input(prompt).strip()
            except UnicodeDecodeError:
                print("Could not read the input. Please type it again.", file=sys.stderr)


def prompt_credentials(exchange):
    from executor.adapters.credentials import API_KEY, credential_spec

    spec = credential_spec(exchange)
    if spec.self_hosted_credential_type == API_KEY:
        if exchange == "phemex":
            print("Use a Read & Trade key.", file=sys.stderr)
        if exchange == "grvt":
            print("Use a Trading Account key with View and Trade only. Use a dedicated API signer, "
                  "never your main wallet. GRVT does not report the signer's full permissions.", file=sys.stderr)
        print("Disable withdrawals and transfers in your exchange settings. "
              "For some keys, the exchange API cannot verify withdrawal permissions.",
              file=sys.stderr)
    values = {}
    try:
        with _prompt_interrupt(), warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            for field in spec.fields:
                if field.multiline:
                    values[field.name] = _read_multiline_secret(field.label, field.max_length)
                else:
                    # getpass disables echo before displaying the invitation to paste.
                    hint = "" if values else "All credential input is hidden. Paste each value and press Enter.\n"
                    values[field.name] = getpass.getpass(f"{hint}{field.label}: ").strip() or field.default or ""
    except getpass.GetPassWarning as exc:
        raise RuntimeError("This terminal cannot hide input. Use --file with a private JSON file.") from exc
    except UnicodeDecodeError:
        raise ValueError(f"Could not read {field.label}. Paste it again.") from None
    return spec.normalize(values).values


def main():
    from executor.adapters.credentials import SPECS

    parser = argparse.ArgumentParser(description="Standalone exchange executor")
    parser.add_argument("--env-file")
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("run", "status", "enable", "disable", "key-check", "accounts", "migrate", "update-check"):
        commands.add_parser(name)
    health = commands.add_parser("health")
    health.add_argument("--connected", action="store_true")
    keygen = commands.add_parser("keygen")
    keygen.add_argument("--file", required=True)
    init = commands.add_parser("init")
    init.add_argument("--owner", type=int, required=True)
    init.add_argument("--direct-ip", type=ipaddress.IPv4Address, required=True)
    reconcile = commands.add_parser("reconcile-deal")
    reconcile.add_argument('--deal', required=True)
    add_account = commands.add_parser("add-account", help="Open the exchange account setup wizard.")
    add_account.add_argument("--exchange", type=str.lower, choices=sorted(SPECS))
    add_account.add_argument("--label", type=_account_label)
    add_account.add_argument("--file", help="Read a private JSON file instead of prompting.")
    for name in ("rotate-account", "rename-account", "disconnect-account", "recheck-account", "acknowledge-account"):
        account = commands.add_parser(name)
        selectable = name in ("rotate-account", "recheck-account", "disconnect-account")
        account.add_argument("--account", required=not selectable,
                             help="Account ID. Omit to choose by number." if selectable else "Account ID.")
        if name == 'rotate-account':
            account.add_argument("--file", help="Read a private JSON file instead of prompting.")
        elif name == 'rename-account':
            account.add_argument("--label", type=_account_label, required=True)
        elif name == 'acknowledge-account':
            account.add_argument('--reviewed-at',required=True)
    args = parser.parse_args()
    if args.action == "add-account":
        specified = (args.exchange, args.label, args.file)
        if any(value is not None for value in specified) and not (args.exchange and args.label):
            add_account.error("Use --exchange and --label together, or run add-account without options")
    if args.action == "rotate-account" and args.file is not None and not args.account:
        parser.error("Use --account with --file, or run rotate-account without options")
    load_executor_env(args.env_file)
    from executor.common.logging_setup import configure_logging
    configure_logging("EXECUTOR_LOG_LEVEL")
    if args.action == "run":
        from executor.observability import enable_fatal_tracebacks
        enable_fatal_tracebacks()
    asyncio.run(initialize(args) if args.action == "init" else run() if args.action == "run" else operator(args))


if __name__ == "__main__":
    main()
