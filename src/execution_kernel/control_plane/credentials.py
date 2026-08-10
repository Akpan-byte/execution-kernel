# CHANGE_SUMMARY
# 2026-08-09  opencode
#   - Added CredentialStore: Fernet-encrypted at-rest store for broker API keys.
#   - Keys are referenced by account_id + name; the kernel never sees plaintext.
#   - Supports set / get / rotate / list / delete and a masked view for the UI.
# 2026-08-10  kilo
#   - Hardened file permissions: Fernet key and encrypted store are created and
#     enforced as 0o600; insecure key-file permissions raise PermissionError.
#   - Masked view no longer leaks first/last characters of the secret.
#   - Added delete_account() to purge all credentials for an account without
#     decrypting each value.
# WHY: Phase 10 requires API keys stored encrypted at rest, addressable by
#      key-id, and rotatable without a kernel restart. Hardening prevents
#      credential leakage through filesystem permissions, logs, and UI masks.

"""Encrypted at-rest credential store (Fernet)."""

from __future__ import annotations

import json
import os
import stat
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken

__all__ = ["Credential", "CredentialStore"]

# Credentials are encrypted, but the file should still be readable only by the
# owner.  0o600 = owner read/write, no group/other access.
_SAFE_FILE_MODE = 0o600


@dataclass(frozen=True, slots=True)
class Credential:
    """A single stored credential entry (ciphertext + metadata only)."""

    account_id: str
    name: str
    ciphertext: str
    created_at: str
    updated_at: str


def _mask(secret: str) -> str:
    """Return a UI-safe masked form that leaks no characters."""
    if not secret:
        return ""
    return "***" if len(secret) <= 2 else f"***{len(secret)} chars***"


def _check_key_permissions(path: Path) -> None:
    """Raise if the Fernet key file is readable or writable by anyone but owner."""
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(
            f"Insecure permissions on credential key file {path}: {oct(mode)}; "
            "expected 0o600. Remove group/other read/write access or rotate the key."
        )


def _chmod_if_needed(path: Path, mode: int = _SAFE_FILE_MODE) -> None:
    """Restrict file permissions to ``mode`` if they are looser."""
    current = stat.S_IMODE(path.stat().st_mode)
    if current != mode:
        os.chmod(path, mode)


class CredentialStore:
    """Fernet-encrypted JSON store keyed by (account_id, name)."""

    def __init__(self, key_path: Path, store_path: Path) -> None:
        self._key_path = Path(key_path)
        self._store_path = Path(store_path)
        self._fernet = self._load_or_create_key()
        self._entries: dict[str, dict[str, Credential]] = {}
        self._load()

    # -- key lifecycle --------------------------------------------------------

    def _load_or_create_key(self) -> Fernet:
        if self._key_path.exists():
            _check_key_permissions(self._key_path)
            return Fernet(self._key_path.read_text(encoding="utf-8").strip())
        key = Fernet.generate_key()
        self._key_path.parent.mkdir(parents=True, exist_ok=True)
        self._key_path.write_text(key.decode("ascii"), encoding="utf-8")
        os.chmod(self._key_path, _SAFE_FILE_MODE)
        return Fernet(key)

    # -- persistence ----------------------------------------------------------

    def _load(self) -> None:
        if not self._store_path.exists():
            return
        _chmod_if_needed(self._store_path)
        try:
            payload = json.loads(self._store_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        for account_id, creds in payload.items():
            self._entries.setdefault(account_id, {})
            for name, entry in creds.items():
                self._entries[account_id][name] = Credential(
                    account_id=account_id,
                    name=name,
                    ciphertext=entry["ciphertext"],
                    created_at=entry["created_at"],
                    updated_at=entry["updated_at"],
                )

    def _persist(self) -> None:
        payload: dict[str, dict[str, dict[str, str]]] = {}
        for account_id, creds in self._entries.items():
            payload[account_id] = {
                name: {
                    "ciphertext": c.ciphertext,
                    "created_at": c.created_at,
                    "updated_at": c.updated_at,
                }
                for name, c in creds.items()
            }
        self._store_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._store_path.with_suffix(self._store_path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
        os.chmod(tmp, _SAFE_FILE_MODE)
        os.replace(tmp, self._store_path)
        _chmod_if_needed(self._store_path)

    # -- public API -----------------------------------------------------------

    def set_credential(self, account_id: str, name: str, secret: str) -> Credential:
        """Encrypt and store a secret under (account_id, name)."""
        now = datetime.now(UTC).isoformat()
        existing = self._entries.get(account_id, {}).get(name)
        created = existing.created_at if existing else now
        entry = Credential(
            account_id=account_id,
            name=name,
            ciphertext=self._fernet.encrypt(secret.encode("utf-8")).decode("ascii"),
            created_at=created,
            updated_at=now,
        )
        self._entries.setdefault(account_id, {})[name] = entry
        self._persist()
        return entry

    def rotate_credential(self, account_id: str, name: str, secret: str) -> Credential:
        """Rotate a secret in place (creation time preserved)."""
        if name not in self._entries.get(account_id, {}):
            raise KeyError(f"credential not found: {account_id}/{name}")
        return self.set_credential(account_id, name, secret)

    def get_plaintext(self, account_id: str, name: str) -> str:
        """Decrypt a secret; raises KeyError if absent."""
        entry = self._entries.get(account_id, {}).get(name)
        if entry is None:
            raise KeyError(f"credential not found: {account_id}/{name}")
        try:
            return self._fernet.decrypt(entry.ciphertext.encode("ascii")).decode("utf-8")
        except InvalidToken as exc:  # pragma: no cover - needs tampered file
            raise KeyError("decryption failed: store key mismatch") from exc

    def get_masked(self, account_id: str, name: str) -> str:
        """Return a masked view of a secret (decrypts the value in memory)."""
        return _mask(self.get_plaintext(account_id, name))

    def list(self, account_id: str) -> list[dict[str, str]]:
        """Return masked metadata for every credential on an account."""
        out: list[dict[str, str]] = []
        for name, entry in self._entries.get(account_id, {}).items():
            out.append(
                {
                    "account_id": account_id,
                    "name": name,
                    "masked": _mask(self.get_plaintext(account_id, name)),
                    "created_at": entry.created_at,
                    "updated_at": entry.updated_at,
                }
            )
        return out

    def delete(self, account_id: str, name: str) -> None:
        """Remove a stored credential."""
        if name not in self._entries.get(account_id, {}):
            raise KeyError(f"credential not found: {account_id}/{name}")
        del self._entries[account_id][name]
        self._persist()

    def delete_account(self, account_id: str) -> None:
        """Remove every credential stored for an account."""
        if account_id in self._entries:
            del self._entries[account_id]
            self._persist()
