"""Saved chart results, so statistics pages read a snapshot instead of the archive.

Each chart result (activity or seasonality, for one set of options) is kept as
a row in ``statistics_series``. A snapshot request returns the saved row
straight away; if it is from an earlier UTC day it is rebuilt in the
background. A live request recalculates and replaces the row. Rows for a
chart that spans several sites live in the schema of the first site by name.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import asdict, replace
from datetime import UTC, date, datetime
from typing import Any, ClassVar, Literal

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlmodel import select
from ultima_scraper_db_archive import StatisticsSeriesModel

from ..database.factory import MultiSiteDatabaseManager
from .statistics_activity_service import (
    ActivityPoint,
    ActivitySiteSeries,
    ActivityStatistics,
    StatisticsActivityService,
)
from .statistics_seasonality_service import (
    SeasonalityStatistics,
    SeasonalSite,
    StatisticsSeasonalityService,
)

logger = logging.getLogger(__name__)

SeriesKind = Literal["activity", "seasonality"]
StatisticsMode = Literal["snapshot", "live"]
ChartResult = ActivityStatistics | SeasonalityStatistics


def _iso(value: date | None) -> str | None:
    return value.isoformat() if value is not None else None


def _date(value: Any) -> date | None:
    return date.fromisoformat(value) if isinstance(value, str) and value else None


def activity_params(
    sites: list[str],
    metric: str,
    interval: str,
    range_key: str,
    account_date: str,
    start_date: date | None,
    end_date: date | None,
    bucket_offset: int | None,
    user_id: int | None,
) -> dict[str, Any]:
    return {
        "sites": sorted(sites),
        "metric": metric,
        "interval": interval,
        "range": range_key,
        "account_date": account_date,
        "start_date": _iso(start_date),
        "end_date": _iso(end_date),
        "bucket_offset": bucket_offset,
        "user_id": user_id,
    }


def seasonality_params(
    sites: list[str],
    metric: str,
    cycle: str,
    account_date: str,
    start_date: date | None,
    end_date: date | None,
) -> dict[str, Any]:
    return {
        "sites": sorted(sites),
        "metric": metric,
        "cycle": cycle,
        "account_date": account_date,
        "start_date": _iso(start_date),
        "end_date": _iso(end_date),
    }


def _fields_except(data: dict[str, Any], name: str) -> dict[str, Any]:
    return {key: value for key, value in data.items() if key != name}


def activity_from_dict(data: dict[str, Any]) -> ActivityStatistics:
    sites = [
        ActivitySiteSeries(
            **_fields_except(site, "points"),
            points=[ActivityPoint(**point) for point in site.get("points", [])],
        )
        for site in data.get("sites", [])
    ]
    return ActivityStatistics(**_fields_except(data, "sites"), sites=sites)


def seasonality_from_dict(data: dict[str, Any]) -> SeasonalityStatistics:
    sites = [SeasonalSite(**site) for site in data.get("sites", [])]
    return SeasonalityStatistics(**_fields_except(data, "sites"), sites=sites)


def _complete(result: ChartResult) -> bool:
    return all(site.available for site in result.sites)


class StatisticsSnapshots:
    """Read, save and rebuild saved chart results."""

    _rebuilding: ClassVar[set[str]] = set()
    _tasks: ClassVar[set[asyncio.Task[None]]] = set()

    @staticmethod
    def series_key(kind: SeriesKind, params: dict[str, Any]) -> str:
        return f"{kind}:{json.dumps(params, sort_keys=True, separators=(',', ':'))}"

    @staticmethod
    def home_site(params: dict[str, Any]) -> str:
        return str(min(params["sites"]))

    @staticmethod
    def today() -> date:
        return datetime.now(UTC).date()

    # -- storage -----------------------------------------------------------

    @staticmethod
    def _load_sync(site: str, key: str) -> StatisticsSeriesModel | None:
        manager = MultiSiteDatabaseManager().get_or_create_manager(site)
        with manager.get_session() as session:
            session.connection().execute(text("SET TRANSACTION READ ONLY"))
            row = session.exec(
                select(StatisticsSeriesModel).where(
                    StatisticsSeriesModel.series_key == key
                )
            ).one_or_none()
            if row is not None:
                session.expunge(row)
            return row

    @staticmethod
    def _save_sync(
        site: str,
        kind: SeriesKind,
        key: str,
        params: dict[str, Any],
        result: ChartResult,
    ) -> None:
        calculated_at = datetime.fromisoformat(result.calculated_at)
        values = {
            "kind": kind,
            "series_key": key,
            "user_id": params.get("user_id"),
            "bucket_date": calculated_at.astimezone(UTC).date(),
            "calculated_at": calculated_at,
            "payload": {"params": params, "result": asdict(result)},
        }
        statement = pg_insert(StatisticsSeriesModel).values(**values)
        statement = statement.on_conflict_do_update(
            index_elements=[StatisticsSeriesModel.series_key],
            set_={
                name: statement.excluded[name]
                for name in values
                if name != "series_key"
            },
        )
        manager = MultiSiteDatabaseManager().get_or_create_manager(site)
        with manager.get_session() as session:
            session.exec(statement)
            session.commit()

    @staticmethod
    def _stale_shared_sync(site: str, before: date) -> list[tuple[str, dict[str, Any]]]:
        """Site-wide rows (no user) saved before *before*: (kind, params)."""
        manager = MultiSiteDatabaseManager().get_or_create_manager(site)
        with manager.get_session() as session:
            session.connection().execute(text("SET TRANSACTION READ ONLY"))
            rows = session.exec(
                select(StatisticsSeriesModel.kind, StatisticsSeriesModel.payload).where(
                    StatisticsSeriesModel.user_id.is_(None),
                    StatisticsSeriesModel.bucket_date < before,
                )
            ).all()
        return [(kind, payload["params"]) for kind, payload in rows]

    # -- computing ---------------------------------------------------------

    @staticmethod
    async def compute(kind: SeriesKind, params: dict[str, Any]) -> ChartResult:
        if kind == "activity":
            return await StatisticsActivityService.get_activity(
                list(params["sites"]),
                params["metric"],
                params["interval"],
                params["range"],
                params["account_date"],
                True,
                _date(params.get("start_date")),
                _date(params.get("end_date")),
                params.get("bucket_offset"),
                params.get("user_id"),
            )
        return await StatisticsSeasonalityService.get_seasonality(
            list(params["sites"]),
            params["metric"],
            params["cycle"],
            params["account_date"],
            _date(params.get("start_date")),
            _date(params.get("end_date")),
        )

    @classmethod
    async def _compute_and_save(
        cls,
        kind: SeriesKind,
        params: dict[str, Any],
        compute: Callable[[], Awaitable[ChartResult]] | None = None,
    ) -> ChartResult:
        result = await (compute() if compute else cls.compute(kind, params))
        if _complete(result):
            try:
                await asyncio.to_thread(
                    cls._save_sync,
                    cls.home_site(params),
                    kind,
                    cls.series_key(kind, params),
                    params,
                    result,
                )
            except Exception:
                logger.warning(
                    "Could not save the %s statistics snapshot", kind, exc_info=True
                )
        return result

    @classmethod
    def _rebuild_in_background(cls, kind: SeriesKind, params: dict[str, Any]) -> None:
        key = cls.series_key(kind, params)
        if key in cls._rebuilding:
            return
        cls._rebuilding.add(key)

        async def run() -> None:
            try:
                await cls._compute_and_save(kind, params)
            except Exception:
                logger.warning(
                    "Rebuilding the %s statistics snapshot failed", kind, exc_info=True
                )
            finally:
                cls._rebuilding.discard(key)

        task = asyncio.create_task(run())
        cls._tasks.add(task)
        task.add_done_callback(cls._tasks.discard)

    # -- serving -----------------------------------------------------------

    @classmethod
    async def serve(
        cls,
        kind: SeriesKind,
        params: dict[str, Any],
        mode: StatisticsMode,
        compute: Callable[[], Awaitable[ChartResult]],
    ) -> ChartResult:
        """Return a chart from its snapshot, or recalculate it for ``live``.

        A missing snapshot is calculated once and saved; an earlier day's is
        returned as it is while a fresh one is built in the background.
        """
        if not params["sites"]:
            return await compute()
        if mode == "live":
            result = await cls._compute_and_save(kind, params, compute)
            return replace(result, source="live", snapshot_date=None)

        key = cls.series_key(kind, params)
        try:
            row = await asyncio.to_thread(cls._load_sync, cls.home_site(params), key)
        except Exception:
            logger.warning(
                "Could not read the %s statistics snapshot", kind, exc_info=True
            )
            row = None
        if row is None:
            result = await cls._compute_and_save(kind, params, compute)
            return replace(
                result,
                source="snapshot",
                snapshot_date=datetime.fromisoformat(result.calculated_at)
                .astimezone(UTC)
                .date()
                .isoformat(),
            )
        if row.bucket_date < cls.today():
            cls._rebuild_in_background(kind, params)
        data = row.payload["result"]
        saved = (
            activity_from_dict(data)
            if kind == "activity"
            else seasonality_from_dict(data)
        )
        return replace(
            saved, source="snapshot", snapshot_date=row.bucket_date.isoformat()
        )

    @classmethod
    async def rebuild_stale(cls, site: str) -> int:
        """Rebuild every site-wide chart saved in *site* before today.

        Runs after the daily totals build; a profile's chart is rebuilt the
        next time it is viewed instead, since there is one per user.
        """
        stale = await asyncio.to_thread(cls._stale_shared_sync, site, cls.today())
        rebuilt = 0
        for kind, params in stale:
            try:
                await cls._compute_and_save(kind, params)  # type: ignore[arg-type]
                rebuilt += 1
            except Exception:
                logger.warning(
                    "Daily rebuild of a %s chart failed", kind, exc_info=True
                )
        return rebuilt
