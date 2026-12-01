"""The sites the backend offers, from the site API's own lists.

``ENABLED_SITE_KEYS`` are the sites listings, filters and sign-in imports offer
(``ultima_scraper_api.ENABLED_SITES_LITERALS``); ``SUPPORTED_SITE_KEYS`` also
counts sites that have an archive schema but are switched off. Use these
instead of spelling site names out, so a new site appears everywhere at once.
"""

from __future__ import annotations

from typing import TypeIs

from ultima_scraper_api import (
    SUPPORTED_SITES,
    SUPPORTED_SITES_LITERALS,
    get_enabled_sites,
    get_site_title,
)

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
