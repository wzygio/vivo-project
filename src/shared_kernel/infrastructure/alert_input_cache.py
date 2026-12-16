"""Process-local input reuse for file-backed alerts, independent of the UI and HTTP caches."""
from __future__ import annotations

from _thread import LockType
from collections import OrderedDict
from collections.abc import Callable, Hashable
from copy import deepcopy
from dataclasses import dataclass, field
from functools import partial, update_wrapper
from threading import Lock
from time import monotonic
from typing import Generic, TypeVar
from weakref import WeakSet

import pandas as pd

T = TypeVar("T")
Key = tuple[Hashable, ...]
Sheets = dict[str, pd.DataFrame]
_caches: WeakSet[AlertInputCache] = WeakSet()
_registry_lock = Lock()


@dataclass
class _Entry(Generic[T]):
    lock: LockType = field(default_factory=Lock)
    expires: float = float("-inf")
    value: T = field(init=False, repr=False)


class AlertInputCache(Generic[T]):
    """Bounded LRU with a per-version lock. Clearing detaches even an in-flight load."""

    def __init__(self, *, max_entries: int, ttl: int) -> None:
        if max_entries <= 0 or ttl <= 0:
            raise ValueError("Cache capacity and lifetime must be positive")
        self._capacity = max_entries
        self._ttl = ttl
        self._lock = Lock()
        self._entries: OrderedDict[Key, _Entry[T]] = OrderedDict()
        with _registry_lock:
            _caches.add(self)

    def get(self, key: Key, load: Callable[[], T]) -> T:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                entry = self._entries[key] = _Entry[T]()
                if len(self._entries) > self._capacity:
                    self._entries.popitem(last=False)
            else:
                self._entries.move_to_end(key)

        with entry.lock:
            if monotonic() >= entry.expires:
                entry.value = load()
                entry.expires = monotonic() + self._ttl
            return deepcopy(entry.value)

    def clear(self, *key: Hashable) -> None:
        with self._lock:
            if key:
                self._entries.pop(key, None)
            else:
                self._entries.clear()


class _CachedWorkbook(AlertInputCache[Sheets]):
    def __init__(self, reader: Callable[[str, int, int], Sheets], *, max_entries: int, ttl: int) -> None:
        super().__init__(max_entries=max_entries, ttl=ttl)
        self._read = reader
        update_wrapper(self, reader)

    def __call__(self, path: str, mtime_ns: int, size: int) -> Sheets:
        key = (path, mtime_ns, size)
        return self.get(key, lambda: self._read(*key))


def cached_workbook(*, max_entries: int, ttl: int):
    return partial(_CachedWorkbook, max_entries=max_entries, ttl=ttl)


def clear_alert_input_caches() -> None:
    """Honor the existing application-wide refresh without importing source adapters."""
    with _registry_lock:
        active = list(_caches)
    for cache in active:
        cache.clear()
