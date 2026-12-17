"""Context-bound encryption for locally provisioned exchange credentials.

A random AES-256-GCM key encrypts each credential record; RSA-OAEP-SHA256
wraps it. Both sealing and decryption happen on the executor server.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from Crypto.Cipher import AES, PKCS1_OAEP
from Crypto.Hash import SHA256
from Crypto.PublicKey import RSA
from Crypto.Random import get_random_bytes

from executor.common.private_file import open_private_file, publish_private_file

_ENVELOPE_VERSION = "rsa-oaep-aes-gcm-v1"
_NONCE_BYTES = 12
_TAG_BYTES = 16
_MAX_ENVELOPE_BYTES = 32 * 1024


def _b64encode(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _b64decode(value: object, field: str) -> bytes:
    text = str(value or "")
    if len(text) > _MAX_ENVELOPE_BYTES * 2:
        raise ValueError(f"{field} is too large")
    try:
        return base64.b64decode(text, validate=True)
    except Exception as exc:
        raise ValueError(f"{field} is not valid base64") from exc


def credential_context(
    *,
    user_id: int,
    account_id: str,
    credential_version_id: str,
    exchange: str,
) -> bytes:
    payload = credential_context_payload(
        user_id=user_id,
        account_id=account_id,
        credential_version_id=credential_version_id,
        exchange=exchange,
    )
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def credential_context_payload(
    *,
    user_id: int,
    account_id: str,
    credential_version_id: str,
    exchange: str,
) -> dict:
    return {
        "accountId": str(account_id),
        "credentialVersionId": str(credential_version_id),
        "exchange": str(exchange).lower(),
        "purpose": "exchange-credentials",
        "schema": 1,
        "userId": int(user_id),
    }


def _key_id(key: RSA.RsaKey) -> str:
    public_der = key.public_key().export_key(format="DER")
    return hashlib.sha256(public_der).hexdigest()[:24]


def _validate_key_directory(path: Path) -> None:
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise RuntimeError(f"Guard key path must be a non-symlink directory: {path}")
    if info.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
        raise RuntimeError(f"Guard key directory must have mode 0700: {path}")
    if info.st_uid not in (0, os.geteuid()):
        raise RuntimeError(f"Guard key directory must be owned by root or the Guard uid: {path}")


@dataclass(frozen=True)
class PublicEncryptionKey:
    key_id: str
    spki_der_base64: str

    def as_payload(self) -> dict:
        return {
            "algorithm": _ENVELOPE_VERSION,
            "keyId": self.key_id,
            "publicKeySpki": self.spki_der_base64,
        }


class KeyRing:
    def __init__(self, keys: Mapping[str, RSA.RsaKey], active_key_id: str) -> None:
        self._keys = dict(keys)
        if active_key_id not in self._keys:
            raise RuntimeError(f"active Guard key {active_key_id!r} is not loaded")
        self.active_key_id = active_key_id

    @classmethod
    def load(cls, directory: Path, active_key_id: str = "") -> KeyRing:
        if not directory.exists():
            raise RuntimeError(f"Execution Guard key directory does not exist: {directory}")
        _validate_key_directory(directory)
        keys: dict[str, RSA.RsaKey] = {}
        for path in sorted(directory.glob("*.key")):
            try:
                with open_private_file(path, binary=True) as file:
                    key = RSA.import_key(file.read())
            except (ValueError, IndexError, TypeError) as exc:
                raise RuntimeError(f"invalid Guard private key file: {path}") from exc
            if not key.has_private():
                raise RuntimeError(f"Guard key file has no private key: {path}")
            if key.size_in_bits() < 3072:
                raise RuntimeError(f"Guard RSA key must be at least 3072 bits: {path}")
            key_id = _key_id(key)
            if key_id in keys:
                raise RuntimeError(f"duplicate Guard key id {key_id}")
            keys[key_id] = key
        if not keys:
            raise RuntimeError(f"no *.key private keys found in {directory}")
        if active_key_id:
            selected = active_key_id
        elif len(keys) == 1:
            selected = next(iter(keys))
        else:
            raise RuntimeError(
                "EXECUTION_GUARD_ACTIVE_KEY_ID is required when multiple keys are loaded"
            )
        return cls(keys, selected)

    @property
    def public_key(self) -> PublicEncryptionKey:
        key = self._keys[self.active_key_id]
        return PublicEncryptionKey(
            self.active_key_id,
            _b64encode(key.public_key().export_key(format="DER")),
        )

    def decrypt_json(self, envelope: Mapping[str, object], context: bytes) -> dict:
        if str(envelope.get("version") or "") != _ENVELOPE_VERSION:
            raise ValueError("unsupported encrypted credential envelope")
        key_id = str(envelope.get("keyId") or "")
        try:
            private_key = self._keys[key_id]
        except KeyError as exc:
            raise ValueError("credential envelope references an unavailable key") from exc
        wrapped_key = _b64decode(envelope.get("wrappedKey"), "wrappedKey")
        nonce = _b64decode(envelope.get("nonce"), "nonce")
        encrypted = _b64decode(envelope.get("ciphertext"), "ciphertext")
        if len(nonce) != _NONCE_BYTES or len(encrypted) <= _TAG_BYTES:
            raise ValueError("encrypted credential envelope is truncated")
        try:
            data_key = PKCS1_OAEP.new(private_key, hashAlgo=SHA256).decrypt(wrapped_key)
            if len(data_key) != 32:
                raise ValueError("invalid wrapped data key")
            body, tag = encrypted[:-_TAG_BYTES], encrypted[-_TAG_BYTES:]
            cipher = AES.new(data_key, AES.MODE_GCM, nonce=nonce, mac_len=_TAG_BYTES)
            cipher.update(context)
            plaintext = cipher.decrypt_and_verify(body, tag)
            payload = json.loads(plaintext.decode("utf-8"))
        except Exception as exc:
            raise ValueError("credential envelope authentication failed") from exc
        if not isinstance(payload, dict):
            raise ValueError("credential payload must be an object")
        return payload

    def encrypt_json(self, payload: Mapping[str, object], context: bytes) -> dict:
        """Encrypt locally supplied credentials; plaintext never leaves the executor."""
        key = self._keys[self.active_key_id]
        data_key = get_random_bytes(32)
        nonce = get_random_bytes(_NONCE_BYTES)
        cipher = AES.new(data_key, AES.MODE_GCM, nonce=nonce, mac_len=_TAG_BYTES)
        cipher.update(context)
        body, tag = cipher.encrypt_and_digest(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        )
        wrapped = PKCS1_OAEP.new(key.public_key(), hashAlgo=SHA256).encrypt(data_key)
        return {
            "version": _ENVELOPE_VERSION,
            "keyId": self.active_key_id,
            "wrappedKey": _b64encode(wrapped),
            "nonce": _b64encode(nonce),
            "ciphertext": _b64encode(body + tag),
        }


def generate_private_key(path: Path, bits: int = 3072) -> str:
    """Create a new binary DER key without ever printing the private material."""
    if bits < 3072:
        raise ValueError("Guard RSA key must be at least 3072 bits")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _validate_key_directory(path.parent)
    if path.exists():
        raise FileExistsError(path)
    key = RSA.generate(bits)
    publish_private_file(path, key.export_key(format="DER", passphrase=None, pkcs=8))
    return _key_id(key)
