"""Publish signed installers and verify releases independently of the trading connection."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shlex
import sys
import tomllib
from importlib.metadata import version
from pathlib import Path

import aiohttp
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from yarl import URL

from executor.channel import signed_frame, verified_frame
from executor.connection import load_identity, public_identity, validate_endpoint
from executor.protocol import PROTOCOL_VERSION, GuardProtocolError

_PURPOSE = "spreadex-executor-releases"
_MAX_INDEX_BYTES = 64 * 1024
_VERSION = re.compile(r"(?:0|[1-9][0-9]{0,8})(?:\.(?:0|[1-9][0-9]{0,8})){2}")
_IMAGE = re.compile(r"[a-z0-9][a-z0-9./:_-]*@sha256:[a-f0-9]{64}")


def _version(text):
    if not isinstance(text, str) or not _VERSION.fullmatch(text):
        raise ValueError("expected a stable release version")
    return tuple(map(int, text.split(".")))


def _releases(body):
    if (set(body) != {"purpose", "protocols", "releases"} or body["purpose"] != _PURPOSE
            or not isinstance(body["protocols"], list) or not body["protocols"]
            or any(type(value) is not int or value < 1 for value in body["protocols"])
            or not isinstance(body["releases"], list)):
        raise ValueError("invalid release index")
    seen = set()
    for release in body["releases"]:
        if not isinstance(release, dict) or set(release) != {"version", "protocol", "image"}:
            raise ValueError("invalid release")
        number = _version(release["version"])
        if (number in seen or type(release["protocol"]) is not int or release["protocol"] < 1
                or not isinstance(release["image"], str) or not _IMAGE.fullmatch(release["image"])):
            raise ValueError("invalid release")
        seen.add(number)
        yield number, release


def select_release(raw, public_key, *, installed=None):
    current = _version(installed) if installed is not None else ()
    body = verified_frame(raw, public_key)
    eligible = [(number, release) for number, release in _releases(body)
                if number > current and release["protocol"] in body["protocols"]]
    return max(eligible, key=lambda item: item[0], default=(current, None))[1]


def _https_url(url):
    endpoint = URL(url)
    if (not url.startswith("https://") or not endpoint.host or endpoint.port == 0
            or endpoint.user is not None or endpoint.fragment):
        raise ValueError("invalid release URL")
    return endpoint


def release_channel():
    url = os.environ.get("EXECUTOR_RELEASE_URL", "")
    key = os.environ.get("EXECUTOR_RELEASE_KEY", "")
    if not url and not key:
        return None
    return _https_url(url), Ed25519PublicKey.from_public_bytes(base64.b64decode(key, validate=True))


async def latest_release(channel):
    endpoint, public_key = channel
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5), trust_env=False) as session:
        async with session.get(endpoint, allow_redirects=False) as response:
            if response.status != 200:
                raise ValueError("release index is unavailable")
            body = bytearray()
            async for chunk in response.content.iter_chunked(8192):
                body.extend(chunk)
                if len(body) > _MAX_INDEX_BYTES:
                    raise ValueError("release index is too large")
    return select_release(bytes(body), public_key, installed=version("spreadex-executor"))


# The owner copies this entire command from the independently published release.
# Pin the signature here too, so the file host cannot substitute an older signed installer.
_INSTALL = (
    'set -euo pipefail; umask 077; '
    'if ! command -v curl >/dev/null || ! command -v openssl >/dev/null; then '
    'sudo apt-get update; sudo apt-get install -y curl openssl; fi; '
    'd=$(mktemp -d); trap \'rm -rf -- "$d"\' EXIT; '
    'printf %s "$2" | base64 -d > "$d/key"; printf %s "$3" | base64 -d > "$d/sig"; '
    'curl -qfsSLg --proto "=https" --proto-redir "=https" --max-time 90 '
    '--max-filesize 1048576 -o "$d/install.sh" -- "$1"; '
    'openssl pkeyutl -verify -pubin -inkey "$d/key" -keyform DER -rawin '
    '-sigfile "$d/sig" -in "$d/install.sh"; '
    'sudo bash "$d/install.sh" bootstrap'
)


def build_installer(index, key, *, installer_url, release_url, engine_url, engine_key):
    """Build offline from the same source tree and signed index as the published image."""
    source = Path(__file__).parent
    publisher = key.public_key()
    if publisher == engine_key:
        raise ValueError("use a dedicated offline release key")
    if len(index) > _MAX_INDEX_BYTES:
        raise ValueError("release index is too large")
    release = select_release(index, publisher)
    package = tomllib.loads((source / "pyproject.toml").read_text())["project"]
    if not release or release["version"] != package["version"] or release["protocol"] != PROTOCOL_VERSION:
        raise ValueError("the newest supported release must match this source version and protocol")
    for url in (installer_url, release_url, engine_url):
        if not url.isascii() or not url.isprintable() or any(c in url for c in " $#'\"\\"):
            raise ValueError("invalid installation URL")
    _https_url(installer_url)
    _https_url(release_url)
    if not validate_endpoint(engine_url).startswith("wss://"):
        raise ValueError("installation requires WSS")

    def encoded(data):
        return base64.b64encode(data).decode("ascii")

    # The installed copy also pins the release channel for future updates.
    args = shlex.join(["bootstrap", release["image"], engine_url,
                       encoded(engine_key.public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))])
    # Repeat setup can target an older installed image. Ship the prompt with the signed installer.
    token_reader = (source / "secret_input.py").read_text(encoding="utf-8")
    header = (
        "#!/usr/bin/env bash\n"
        f"readonly signed_release_url={shlex.quote(release_url)}\n"
        f"readonly signed_release_key={encoded(publisher.public_bytes_raw())}\n"
        f"readonly signed_token_reader={shlex.quote(token_reader)}\n"
        f'if [[ ${{1:-}} == bootstrap ]]; then set -- {args}; fi\n'
    )
    installer = header.encode() + (source / "manage.sh").read_bytes()
    public_der = publisher.public_bytes(Encoding.DER, PublicFormat.SubjectPublicKeyInfo)
    command = shlex.join(["bash", "-c", _INSTALL, "install", installer_url,
                          encoded(public_der), encoded(key.sign(installer))])
    return installer, command


def main():
    import asyncio

    parser = argparse.ArgumentParser(description="Spreadex Executor release index")
    subcommands = parser.add_subparsers(dest="action", required=True)
    subcommands.add_parser("latest")
    sign = subcommands.add_parser("sign")
    sign.add_argument("index", type=Path, help="JSON object with supported protocols and releases")
    sign.add_argument("key", type=Path, help="Publisher's offline Ed25519 private key")
    installer = subcommands.add_parser("installer", help="Sign a first install and print its release command")
    installer.add_argument("index", type=Path, help="Signed release index")
    installer.add_argument("key", type=Path, help="Publisher's offline Ed25519 private key")
    installer.add_argument("--engine-key", required=True, type=Path, help="Trading server public PEM")
    installer.add_argument("--engine-url", required=True)
    installer.add_argument("--release-url", required=True)
    installer.add_argument("--installer-url", required=True)
    installer.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.action == "sign":
        payload = {**json.loads(args.index.read_bytes()), "purpose": _PURPOSE}
        list(_releases(payload))
        signed = (signed_frame(payload, load_identity(args.key)) + "\n").encode()
        if len(signed) > _MAX_INDEX_BYTES:
            parser.error(f"release index is too large ({len(signed)} bytes, limit {_MAX_INDEX_BYTES}). "
                         "Remove obsolete releases and sign again.")
        sys.stdout.buffer.write(signed)
        return
    if args.action == "installer":
        script, command = build_installer(
            args.index.read_bytes(), load_identity(args.key), installer_url=args.installer_url,
            release_url=args.release_url, engine_url=args.engine_url, engine_key=public_identity(args.engine_key),
        )
        with args.output.open("xb") as output:
            output.write(script)
        print(command)
        return
    try:
        channel = release_channel()
        if channel is None:
            raise ValueError("no configured release channel")
        release = asyncio.run(latest_release(channel))
    except (OSError, aiohttp.ClientError, ValueError, GuardProtocolError):
        parser.exit(1, "Could not verify the release list. Check the release channel and try again.\n")
    if release is not None:
        print(release["image"])


if __name__ == "__main__":
    main()
