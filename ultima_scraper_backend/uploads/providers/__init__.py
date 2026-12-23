"""File hosts uploads can go to."""

from __future__ import annotations

from typing import Any

from .base import (
    AccountCredentials,
    AccountFull,
    CaptchaRequired,
    CreatedAccount,
    PartSession,
    ProviderError,
    Quota,
    RemoteFile,
    UploadProvider,
)
from .gofile import GofileProvider
from .mega import MegaProvider

PROVIDERS: dict[str, UploadProvider] = {
    MegaProvider.name: MegaProvider(),
    GofileProvider.name: GofileProvider(),
}


def get_provider(name: str) -> UploadProvider:
    provider = PROVIDERS.get(name.lower())
    if provider is None:
        raise ValueError(f"Unknown upload provider {name!r}")
    return provider


def describe_providers() -> list[dict[str, Any]]:
    return [
        {
            "name": provider.name,
            "label": provider.label,
            "default_quota": provider.default_quota,
            "supports_auto_accounts": provider.supports_auto_accounts,
            "requires_mailbox": provider.requires_mailbox,
            "supports_folder_links": provider.supports_folder_links,
            "available_here": provider.available(),
        }
        for provider in PROVIDERS.values()
    ]


__all__ = [
    "PROVIDERS",
    "AccountCredentials",
    "AccountFull",
    "CaptchaRequired",
    "CreatedAccount",
    "PartSession",
    "ProviderError",
    "Quota",
    "RemoteFile",
    "UploadProvider",
    "describe_providers",
    "get_provider",
]
