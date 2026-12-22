"""Hidden terminal input shared by the account CLI and the signed VPS installer.

The installer runs this file on the host, before Compose has any settings.
Keep it standalone and standard-library only.
"""
import http.client
import json
import os
import re
import secrets
import sys
import termios
import time
import tty
from contextlib import closing

_MASK = "•" * 8 + "…"


def read_secret(prompt: str, *, max_length: int, multiline: bool = False) -> str:
    if not sys.stdin.isatty():
        raise RuntimeError("This terminal cannot hide input.")
    fd = sys.stdin.fileno()
    previous = termios.tcgetattr(fd)
    value = []
    length = 0
    line_start = 0
    try:
        # No echo or canonical line limit, even for long pasted cookie headers.
        tty.setcbreak(fd, termios.TCSAFLUSH)
        print(prompt, end="", file=sys.stderr, flush=True)
        # Drop any read-ahead with this stream, never pass it to a visible prompt.
        with os.fdopen(os.dup(fd), encoding="utf-8", errors="surrogateescape") as stream:
            while True:
                char = stream.read(1)
                if not char or char == "\x04":
                    raise EOFError
                if char == "\n" and (not multiline or length == line_start):
                    break
                had_input = bool(length)
                if char in ("\b", "\x7f", "\x15"):  # Backspace, DEL, Ctrl+U
                    length = line_start if char == "\x15" else max(line_start, length - 1)
                    del value[length:]
                else:
                    # Drain oversized pastes with echo off, bounding retained data.
                    if length < max_length:
                        value.append(char)
                    length += 1
                    if char == "\n":
                        line_start = length
                if had_input != bool(length):
                    print(_MASK if length else "\b \b" * len(_MASK), end="", file=sys.stderr, flush=True)
    except termios.error:
        raise RuntimeError("This terminal cannot hide input.") from None
    finally:
        termios.tcsetattr(fd, termios.TCSAFLUSH, previous)
        print(file=sys.stderr)
    # Multiline input includes the newline immediately before the empty line.
    if length > max_length + int(multiline):
        raise ValueError("Input is too long.")
    return "".join(value).strip()


def _telegram(token: str, method: str):
    # A direct HTTPS request never follows redirects or exposes the token in argv.
    with closing(http.client.HTTPSConnection("api.telegram.org", timeout=10)) as connection:
        connection.request("GET", f"/bot{token}/{method}")
        response = connection.getresponse()
        if response.status in (401, 404):
            return None
        if response.status == 429:
            raise SystemExit("Telegram rate limit reached. Please try again later.")
        if response.status != 200:
            raise OSError
        body = json.loads(response.read(1024 * 1024))
    if not isinstance(body, dict) or body.get("ok") is not True:
        raise ValueError("Unexpected Telegram response.")
    return body.get("result")


def _bot_username(token: str) -> str | None:
    if not re.fullmatch(r"[1-9][0-9]*:[A-Za-z0-9_-]+", token):
        return None
    bot = _telegram(token, "getMe")
    if bot is None:
        return None
    if not isinstance(bot, dict) or bot.get("is_bot") is not True or str(bot.get("id")) != token.partition(":")[0]:
        raise ValueError("Unexpected Telegram bot.")
    username = bot.get("username")
    if not isinstance(username, str) or not re.fullmatch(r"[A-Za-z0-9_]+", username):
        raise ValueError("Invalid Telegram username.")
    return username


def _confirm_new_bot(token: str, chat_id: int) -> int:
    command = f"/start {secrets.token_urlsafe(24)}"
    print("Different bot. Within 2 minutes send this line to the verified bot "
          f"from your linked Telegram account in a private chat:\n\n{command}\n", file=sys.stderr)
    deadline = time.monotonic() + 120
    offset = 0
    try:
        while time.monotonic() < deadline:
            updates = _telegram(token, f"getUpdates?offset={offset}&timeout=5&limit=20")
            if not isinstance(updates, list):
                raise ValueError
            for update in updates:
                if (not isinstance(update, dict) or type(update.get("update_id")) is not int
                        or update["update_id"] < offset):
                    raise ValueError
                offset = update["update_id"] + 1
                message = update.get("message")
                if not isinstance(message, dict) or message.get("text") != command:
                    continue
                chat, sender = message.get("chat"), message.get("from")
                if (isinstance(chat, dict) and isinstance(sender, dict) and chat.get("type") == "private"
                        and chat.get("id") == sender.get("id") == chat_id and time.monotonic() < deadline):
                    return offset
    except (OSError, http.client.HTTPException, ValueError, RecursionError):
        raise SystemExit("Could not check messages. Use a dedicated bot without another poller or webhook.") from None
    raise SystemExit("Telegram confirmation timed out. Token unchanged.")


def _verify_bot(token: str) -> str | None:
    for attempt in range(2):
        try:
            return _bot_username(token)
        except (OSError, http.client.HTTPException, ValueError, RecursionError):
            # Network errors may contain the full token-bearing request URL.
            if attempt:
                raise SystemExit("Could not verify the bot with Telegram. Check connectivity and retry.") from None
            print("Could not verify the bot with Telegram. Retrying...", file=sys.stderr)
            time.sleep(1)


def verified_token(*, saved: bool) -> str:
    current = os.environ.get("EXECUTOR_TELEGRAM_TOKEN", "")
    interactive = sys.stdin.isatty()
    prompt = "Telegram bot token" + (" (press Enter to keep the saved token)" if saved else "") + ": "
    token = "" if saved and interactive else current
    if not interactive and not saved and not token:
        token = input().strip()
    while True:
        if interactive and not token:
            try:
                token = read_secret(prompt, max_length=4096)
                if saved and not token:
                    token = current
            except ValueError:
                token = ""
        if username := _verify_bot(token):
            print(f"Telegram bot verified: @{username}", file=sys.stderr)
            return token
        if not interactive:
            raise SystemExit("Invalid Telegram bot token.")
        print("Invalid Telegram bot token. Please try again.", file=sys.stderr)
        token = ""


def _main(args: list[str]) -> None:
    if args == ["--status"]:
        username = _verify_bot(os.environ.get("EXECUTOR_TELEGRAM_TOKEN", ""))
        print(f"@{username} (verified)" if username else "invalid token")
        return
    if len(args) == 3 and args[0] == "--change":
        if not sys.stdin.isatty():
            raise SystemExit("Run change-token in an interactive terminal.")
        token = verified_token(saved=False)
        if token.partition(":")[0] != args[1]:
            token = f"{token} {_confirm_new_bot(token, int(args[2]))}"
    elif not args or args == ["--saved"]:
        token = verified_token(saved=bool(args))
    else:
        raise SystemExit("Invalid token prompt arguments.")
    # Only the installer reads this pipe. Never print the token to the terminal.
    os.write(3, token.encode("ascii"))


if __name__ == "__main__":
    try:
        _main(sys.argv[1:])
    except (KeyboardInterrupt, EOFError):
        raise SystemExit("Setup cancelled.") from None
    except (OSError, termios.error, RuntimeError, ValueError):
        raise SystemExit("Could not read the Telegram bot token.") from None
