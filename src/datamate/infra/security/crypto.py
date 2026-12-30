"""Zero-dependency Authenticated Encryption At-Rest (Encrypt-then-MAC: HKDF-SHA256 + CTR + HMAC-SHA256).

Protects connector secrets (`client_secret`, `access_token`, `bearer_token`, etc.) stored in SQLite/Postgres
so database dumps never expose raw third-party credentials.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
from pathlib import Path
from typing import Any

from pydantic import SecretStr

_PREFIX = "enc:v1:"
SECRET_CONFIG_KEYS = frozenset({"api_key", "access_token", "client_secret", "bearer_token", "password", "secret"})


def _hkdf_expand(master_key: bytes, info: bytes, length: int = 32) -> bytes:
    prk = hmac.new(b"datamate-secretbox-v1", master_key, hashlib.sha256).digest()
    out = b""
    counter = 1
    prev = b""
    while len(out) < length:
        prev = hmac.new(prk, prev + info + bytes([counter]), hashlib.sha256).digest()
        out += prev
        counter += 1
    return out[:length]


def _ctr_keystream(enc_key: bytes, nonce: bytes, length: int) -> bytes:
    blocks: list[bytes] = []
    produced = 0
    counter = 0
    while produced < length:
        blk = hmac.new(enc_key, nonce + counter.to_bytes(8, "big"), hashlib.sha256).digest()
        blocks.append(blk)
        produced += len(blk)
        counter += 1
    return b"".join(blocks)[:length]


class SecretBox:
    """Authenticated symmetric encryption box (Encrypt-then-MAC, constant-time verify)."""

    def __init__(self, master_key: bytes) -> None:
        if len(master_key) < 16:
            raise ValueError("Encryption master key must be at least 16 bytes.")
        self._enc_key = _hkdf_expand(master_key, b"enc", 32)
        self._mac_key = _hkdf_expand(master_key, b"mac", 32)

    def encrypt(self, plaintext: str) -> str:
        if plaintext.startswith(_PREFIX):
            return plaintext
        raw = plaintext.encode("utf-8")
        nonce = secrets.token_bytes(16)
        ks = _ctr_keystream(self._enc_key, nonce, len(raw))
        ct = bytes(a ^ b for a, b in zip(raw, ks))
        tag = hmac.new(self._mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
        blob = base64.urlsafe_b64encode(nonce + tag + ct).decode("ascii")
        return f"{_PREFIX}{blob}"

    def decrypt(self, token: str) -> str:
        if not token.startswith(_PREFIX):
            # Backward compatibility for pre-encryption rows
            return token
        blob = base64.urlsafe_b64decode(token[len(_PREFIX) :].encode("ascii"))
        if len(blob) < 48:
            raise ValueError("Corrupted encrypted secret payload.")
        nonce = blob[:16]
        tag = blob[16:48]
        ct = blob[48:]
        expected = hmac.new(self._mac_key, b"v1" + nonce + ct, hashlib.sha256).digest()
        if not hmac.compare_digest(tag, expected):
            raise ValueError("Secret authentication tag mismatch (wrong key or tampered ciphertext).")
        ks = _ctr_keystream(self._enc_key, nonce, len(ct))
        pt = bytes(a ^ b for a, b in zip(ct, ks))
        return pt.decode("utf-8")

    def encrypt_config(self, cfg: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in cfg.items():
            if k.lower() in SECRET_CONFIG_KEYS and v is not None and str(v) != "":
                out[k] = self.encrypt(str(v))
            else:
                out[k] = v
        return out

    def decrypt_config(self, cfg: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in cfg.items():
            if k.lower() in SECRET_CONFIG_KEYS and isinstance(v, str) and v.startswith(_PREFIX):
                out[k] = self.decrypt(v)
            else:
                out[k] = v
        return out


def load_or_create_secret_box(data_root: Path, explicit_key: SecretStr | None = None) -> SecretBox:
    if explicit_key is not None:
        raw_key = explicit_key.get_secret_value().encode("utf-8")
        return SecretBox(hashlib.sha256(raw_key).digest())
    env_key = os.getenv("DATAMATE_ENCRYPTION_KEY", "").strip()
    if env_key:
        return SecretBox(hashlib.sha256(env_key.encode("utf-8")).digest())
    key_file = data_root / ".enc_key"
    key_file.parent.mkdir(parents=True, exist_ok=True)
    if key_file.is_file():
        saved = key_file.read_text(encoding="utf-8").strip()
        return SecretBox(hashlib.sha256(saved.encode("utf-8")).digest())
    generated = secrets.token_urlsafe(48)
    key_file.write_text(generated, encoding="utf-8")
    return SecretBox(hashlib.sha256(generated.encode("utf-8")).digest())
