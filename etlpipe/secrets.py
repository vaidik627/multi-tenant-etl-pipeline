"""Secret lookup. The registry stores only a reference; the value comes from here.

``EnvSecretProvider`` reads environment variables. In production the same
interface would be backed by a secret manager (for example Azure Key Vault).
"""
from __future__ import annotations

import os
from typing import Protocol

from .errors import SecretError


class SecretProvider(Protocol):
    def get(self, ref: str) -> str: ...


class EnvSecretProvider:
    def get(self, ref: str) -> str:
        var = "ETL_SECRET_" + ref.upper().replace("-", "_")
        value = os.environ.get(var)
        if not value:
            raise SecretError(f"Secret '{ref}' not found (expected env var {var})")
        return value


class DictSecretProvider:
    def __init__(self, values: dict[str, str]) -> None:
        self._values = values

    def get(self, ref: str) -> str:
        try:
            return self._values[ref]
        except KeyError:
            raise SecretError(f"Secret '{ref}' not found") from None
