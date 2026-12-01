"""Scrape the messages of every paid subscription an account has.

The job is one subscriptions scrape for the account, marked with
``paid_subscription_messages``. It lists every subscription the site returns,
active and expired, saves them as a refresh does, and then queues one
messages scrape (and, with ``download_media``, its download) per performer
whose subscription has a price.

Which subscriptions are paid is known only to the site, so the per-performer
tasks are spawned by the running task (``TaskResult.new_tasks``) instead of
being planned when the job is created.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterable, Iterable
from typing import Any

from ..helpers.attributes import bound_method
from ..helpers.json_values import is_item_collection, is_mapping
from ..sites import supported_site_title
from .models import Task, TaskType
from .payloads import ScrapeTaskPayload

__all__ = [
    "PAID_SUBSCRIPTION_MESSAGE_SITES",
    "PaidSubscriptionCollector",
    "build_paid_subscription_messages_task",
    "subscription_price",
    "supports_paid_subscription_messages",
]

# Sites whose API lists expired subscriptions and scrapes messages. Privacy
# reads only /subscriptionmanager/subscriptions/active, so it has no expired
# ones to offer. Keep in step with the WebUI's sites list.
PAID_SUBSCRIPTION_MESSAGE_SITES = frozenset({"onlyfans", "fansly", "darkfans"})


def supports_paid_subscription_messages(site: object) -> bool:
    return str(site or "").strip().lower() in PAID_SUBSCRIPTION_MESSAGE_SITES


def _number(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def subscription_price(subscription: Any) -> float:
    """The highest price this subscription has carried; 0 for a free follow.

    OnlyFans keeps what the account paid in ``subscribedByData`` (the price,
    the page's regular price, and each past period in ``subscribes``), so an
    expired subscription to a page that has since gone free still counts. A
    paid page joined on a free trial counts too: it has a regular price.
    Elsewhere the site model's ``get_price()`` is the subscription's price.
    """
    prices: list[float] = []
    raw = getattr(subscription, "__raw__", None)
    by_data = raw.get("subscribedByData") if is_mapping(raw) else None
    if is_mapping(by_data):
        values: list[object] = [by_data.get("price"), by_data.get("regularPrice")]
        periods = by_data.get("subscribes")
        if is_item_collection(periods):
            for period in periods:
                if is_mapping(period):
                    values += [period.get("price"), period.get("regularPrice")]
        prices = [price for value in values if (price := _number(value)) is not None]
    if not prices:
        get_price = getattr(subscription, "get_price", None)
        price = _number(get_price()) if callable(get_price) else None
        if price is not None:
            prices.append(price)
    return max(prices, default=0.0)


def _performer(subscription: Any) -> tuple[int | None, str | None]:
    user = getattr(subscription, "user", None)
    identifier = getattr(subscription, "id", None)
    if identifier is None:
        identifier = getattr(user, "id", None)
    username = getattr(subscription, "username", None) or getattr(user, "username", None)
    try:
        user_id = None if identifier is None else int(identifier)
    except (TypeError, ValueError):
        user_id = None
    return user_id, (str(username) if username else None)


class PaidSubscriptionCollector:
    """Note paid performers as subscriptions stream past.

    Only each performer's ID and username are kept, so a long subscription
    list is not held in memory alongside the save.
    """

    def __init__(self) -> None:
        self.performers: dict[int, str | None] = {}
        self.free = 0
        self.unidentified = 0

    def observe(self, subscription: Any) -> None:
        user_id, username = _performer(subscription)
        if user_id is None or user_id <= 0:
            self.unidentified += 1
            return
        if subscription_price(subscription) <= 0:
            self.free += 1
            return
        if self.performers.get(user_id) is None:
            self.performers[user_id] = username

    def watch(
        self, subscriptions: AsyncIterable[Any] | Iterable[Any] | None
    ) -> AsyncGenerator[Any] | list[Any]:
        """``subscriptions`` as given, observing each item on the way through."""
        if isinstance(subscriptions, AsyncIterable):
            return self._watch_stream(subscriptions)
        items = list(subscriptions or ())
        for subscription in items:
            self.observe(subscription)
        return items

    async def _watch_stream(self, subscriptions: AsyncIterable[Any]) -> AsyncGenerator[Any]:
        try:
            async for subscription in subscriptions:
                self.observe(subscription)
                yield subscription
        finally:
            # Close the source stream too when the consumer stops early.
            close = bound_method(subscriptions, "aclose")
            if close is not None:
                await close()

    def message_tasks(self, planner: Task) -> list[Task]:
        """A messages scrape per paid performer, each followed by its download."""
        from ultima_scraper_api import ContentType

        from .auth_expansion import create_download_task_for_scrape
        from .job_builder import build_task

        payload = planner.payload
        download_media = isinstance(payload, ScrapeTaskPayload) and payload.download_media
        ignore_space = bool(getattr(payload, "ignore_space_requirements", False))
        tasks: list[Task] = []
        for user_id, username in self.performers.items():
            scrape = build_task(
                TaskType.SCRAPE,
                site_name=supported_site_title(planner.site_name),
                user_id=user_id,
                user_username=username or f"u{user_id}",
                content_type=ContentType.MESSAGES,
                auth_id=planner.auth_id,
                download_media=download_media,
                max_items=None,
                ignore_space_requirements=ignore_space,
            )
            tasks.append(scrape)
            if download_media:
                download = create_download_task_for_scrape(scrape)
                if download.payload is not None:
                    download.payload.ignore_space_requirements = ignore_space
                tasks.append(download)
        return tasks


def build_paid_subscription_messages_task(
    *,
    site_name: Any,
    auth_id: int,
    auth_username: str | None = None,
    download_media: bool = True,
    ignore_space_requirements: bool = False,
) -> Task:
    """The subscriptions scrape that queues the account's paid message scrapes."""
    from ultima_scraper_api import ContentType

    from .job_builder import build_task

    task = build_task(
        TaskType.SCRAPE,
        site_name=site_name,
        user_id=auth_id,
        user_username=auth_username or f"auth-{auth_id}",
        content_type=ContentType.SUBSCRIPTIONS,
        auth_id=auth_id,
        download_media=download_media,
        max_items=None,
        ignore_space_requirements=ignore_space_requirements,
    )
    assert isinstance(task.payload, ScrapeTaskPayload)
    task.payload.paid_subscription_messages = True
    return task
