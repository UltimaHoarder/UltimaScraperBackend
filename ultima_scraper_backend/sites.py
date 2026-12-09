"""The sites the backend offers, from the site API's own lists.

``ENABLED_SITE_KEYS`` are the sites listings, filters and sign-in imports offer
(``ultima_scraper_api.ENABLED_SITES_LITERALS``); ``SUPPORTED_SITE_KEYS`` also
counts sites that have an archive schema but are switched off. Use these
instead of spelling site names out, so a new site appears everywhere at once.
"""

from __future__ import annotations

from functools import cache
from typing import TypeIs, get_args

from ultima_scraper_api import (
    SUPPORTED_SITES,
    SUPPORTED_SITES_LITERALS,
    auth_types,
    get_enabled_sites,
    get_site_title,
    message_types,
    user_types,
)
from ultima_scraper_api.apis import site_contract

ENABLED_SITE_KEYS: tuple[str, ...] = tuple(site.lower() for site in get_enabled_sites())
SUPPORTED_SITE_KEYS: tuple[str, ...] = tuple(site.lower() for site in SUPPORTED_SITES)


def site_title(site: str) -> str:
    """The site's display name ("OnlyFans") for any spelling of its key;
    an unknown site comes back as given."""
    try:
        return get_site_title(site)
    except ValueError:
        return site


def is_supported_site(site: str) -> TypeIs[SUPPORTED_SITES_LITERALS]:
    """True for a supported site's display name ("OnlyFans")."""
    return site in SUPPORTED_SITES


def supported_site_title(site: str) -> SUPPORTED_SITES_LITERALS:
    """The display name of a supported site, for any spelling of its key."""
    title = site_title(site)
    if not is_supported_site(title):
        raise ValueError(f"Unsupported site: {site}")
    return title


# Methods the backend's own routes call on a site's classes, beside the ones
# the scraper reads (site_contract's tables), preferred first.
_AUTH_ACTIONS: dict[str, tuple[str, ...]] = {
    "search_chats": ("search_chats",),
    "mass_message_stats": ("get_mass_message_stats",),
    "subscription_count": ("get_subscription_count",),
}
_USER_ACTIONS: dict[str, tuple[str, ...]] = {"buy_subscription": ("buy_subscription",)}
_MESSAGE_ACTIONS: dict[str, tuple[str, ...]] = {"buy_ppv": ("buy_message", "buy_ppv")}


@cache
def site_capabilities() -> dict[str, tuple[str, ...]]:
    """Site key -> the capabilities its classes have, sorted.

    A capability is present exactly when the site's class has one of its
    methods, the same test the scraper and routes make before calling it.
    """
    tables = (
        (auth_types, {**site_contract.AUTH_CAPABILITIES, **_AUTH_ACTIONS}),
        (user_types, {**site_contract.USER_CAPABILITIES, **_USER_ACTIONS}),
        (message_types, _MESSAGE_ACTIONS),
    )
    found: dict[str, set[str]] = {site: set() for site in SUPPORTED_SITE_KEYS}
    for union, table in tables:
        for model in get_args(union):
            # ultima_scraper_api.apis.<site>.classes.<module>
            site = model.__module__.split(".")[2]
            if site in found:
                found[site].update(site_contract.capabilities(model, table))
    return {site: tuple(sorted(names)) for site, names in found.items()}
