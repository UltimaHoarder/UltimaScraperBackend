"""Totals for the users list: exact for few matches, estimated for many.

Counting a million matching creators reads gigabytes and outlasts the statement
timeout. Counting them in an evenly spread sample of users takes a few seconds
and is within a few percent, so only totals with few matches are counted exactly.
"""

import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import ARRAY, BigInteger, any_, func, literal, select, text, true
from sqlalchemy.exc import OperationalError
from ultima_scraper_db_archive import UserModel

from ..database.helpers.profile_probe import probe_profiles
from .user_stats_cache import UserStatsCache

SAMPLE_USERS = 30_000
SAMPLE_SLICES = 2_000
# Smaller sites are quick to count exactly.
SAMPLE_FROM_USERS = 500_000
# With this many matches in the sample the estimate is within about 5%.
ENOUGH_MATCHES = 400
# An exact count of more users than this would time out anyway.
TOO_MANY_TO_COUNT = 100_000
# Fewer than this say too little, even when the exact count timed out.
FEWEST_MATCHES = 25
QUERY_CANCELED = "57014"

# The same users serve every filter, so totals stay comparable between filters.
_samples = UserStatsCache(ttl=600.0, capacity=32)


@dataclass(frozen=True)
class UserSample:
    ids: list[int]
    # How many users each sampled one stands for.
    weight: float


@dataclass(frozen=True)
class UserTotals:
    total: int
    active: int
    inactive: int
    price_sum: float
    free: int
    estimated: bool = False


def _exact(row: Any) -> UserTotals:
    total, active, inactive, price_sum, free = row
    return UserTotals(
        int(total or 0), int(active or 0), int(inactive or 0), float(price_sum or 0.0), int(free or 0)
    )


def estimate_totals(row: Any, weight: float) -> UserTotals:
    """Scale the totals of a sample up, keeping only the digits it can vouch for."""
    found = _exact(row)
    digits = 3 if found.total >= 2_500 else 2 if found.total >= 100 else 1

    def scale(count: int) -> int:
        value = count * weight
        if value < 1:
            return 0
        return int(round(value, digits - 1 - math.floor(math.log10(value))))

    total = scale(found.total)
    return UserTotals(
        total=total,
        active=scale(found.active),
        inactive=scale(found.inactive),
        # Keeps the sample's average price.
        price_sum=found.price_sum / found.total * total if found.total else 0.0,
        free=scale(found.free),
        estimated=True,
    )


def _read_sample(session: Any, site: str, performer_only: bool) -> UserSample | None:
    # The performer index counts only performers.
    size = session.connection().execute(
        text(
            "SELECT c.reltuples FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = :site AND c.relname = :name"
        ),
        {"site": site, "name": "idx_users_performer" if performer_only else "users"},
    ).scalar()
    if size is None or size < SAMPLE_FROM_USERS:
        return None

    def among(query: Any) -> Any:
        return query.where(UserModel.performer.is_(True)) if performer_only else query

    lowest, highest = session.connection().execute(
        among(select(func.min(UserModel.id), func.max(UserModel.id)))
    ).one()
    if lowest is None:
        return None
    # Equal slices at equal distances cover every age of account evenly.
    distance = (highest - lowest + 1) / SAMPLE_SLICES
    width = max(1, math.ceil(distance * min(1.0, SAMPLE_USERS / size)))
    first = lowest + random.random() * max(0.0, distance - width)
    starts = [int(first + number * distance) for number in range(SAMPLE_SLICES)]
    slices = (
        func.unnest(literal(starts, ARRAY(BigInteger)))
        .table_valued("start", name="slices")
        .render_derived()
    )
    # OFFSET 0 keeps the lookup of each slice an index range scan.
    inside = (
        among(
            select(UserModel.id).where(
                UserModel.id >= slices.c.start, UserModel.id < slices.c.start + width
            )
        )
        .correlate(slices)
        .offset(0)
        .lateral("inside")
    )
    ids = session.connection().execute(
        select(inside.c.id).select_from(slices.join(inside, true()))
    ).scalars().all()
    return UserSample(list(ids), max(1.0, distance / width))


def user_sample(session: Any, site: str, performer_only: bool) -> UserSample | None:
    """An evenly spread sample of a site's users, or None if it's small enough to count."""
    return _samples.get(
        (site, session.get_bind(), performer_only),
        lambda: _read_sample(session, site, performer_only),
    )


def read_user_totals(
    session: Any, query: Any, sample: Callable[[], UserSample | None] | None = None
) -> UserTotals:
    """Run the totals query, on a sample alone when that finds enough matches."""
    estimate: UserTotals | None = None
    chosen = sample() if sample is not None else None
    if chosen is not None:
        ids = literal(chosen.ids, ARRAY(BigInteger))
        in_sample = query.where(UserModel.id == any_(ids))
        row = session.exec(probe_profiles(in_sample, *in_sample.selected_columns)).one()
        matches = int(row[0] or 0)
        if matches >= FEWEST_MATCHES:
            estimate = estimate_totals(row, chosen.weight)
        if estimate is not None and (
            matches >= ENOUGH_MATCHES or estimate.total > TOO_MANY_TO_COUNT
        ):
            return estimate
    try:
        return _exact(session.exec(query).one())
    except OperationalError as error:
        if estimate is None or getattr(error.orig, "sqlstate", None) != QUERY_CANCELED:
            raise
        session.rollback()
        return estimate
