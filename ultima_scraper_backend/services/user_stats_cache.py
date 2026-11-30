"""Bounded, short-lived exact user totals with single-flight SQL execution."""
from collections import OrderedDict
from collections.abc import Callable, Hashable
from concurrent.futures import Future
from threading import Lock
from time import monotonic
from typing import Any

# A cache key starts with the site name; the rest identifies the query.
CacheKey = tuple[Hashable, ...]


class UserStatsCache:
    def __init__(
        self,
        ttl: float = 30.0,
        capacity: int = 128,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self.ttl, self.capacity, self.clock = ttl, capacity, clock
        self.lock = Lock()
        # Each key's loader decides its result type, so entries hold Any.
        self.values: OrderedDict[CacheKey, tuple[float, Any]] = OrderedDict()
        self.pending: dict[CacheKey, Future[Any]] = {}
        self.epochs: dict[Hashable, int] = {}

    def invalidate_site(self, site: str) -> None:
        with self.lock:
            self.epochs[site] = self.epochs.get(site, 0) + 1
            for key in list(self.values):
                if key[0] == site:
                    self.values.pop(key)

    def get[T](self, key: CacheKey, load: Callable[[], T]) -> T:
        with self.lock:
            generation = self.epochs.get(key[0], 0)
            key = (*key, generation)
            cached = self.values.get(key)
            if cached and cached[0] > self.clock():
                self.values.move_to_end(key)
                return cached[1]
            self.values.pop(key, None)
            pending = self.pending.get(key)
            if pending is not None:
                future: Future[Any] = pending
                owner = False
            else:
                future = self.pending[key] = Future()
                owner = True
        if not owner:
            return future.result()
        try:
            result = load()
        except BaseException as error:
            with self.lock:
                self.pending.pop(key, None)
            future.set_exception(error)
            raise
        with self.lock:
            if self.epochs.get(key[0], 0) == generation:
                self.values[key] = (self.clock() + self.ttl, result)
                self.values.move_to_end(key)
            while len(self.values) > self.capacity:
                self.values.popitem(last=False)
            self.pending.pop(key, None)
        future.set_result(result)
        return result


user_stats_cache = UserStatsCache()
