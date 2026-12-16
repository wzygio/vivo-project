"""Workbook and capability snapshots have the same cache semantics in UI and batch runs."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pandas as pd
import pytest

from src.shared_kernel.infrastructure import alert_input_cache as cache


def test_cached_versions_are_isolated_expire_and_can_be_cleared_individually(monkeypatch):
    now = 0
    monkeypatch.setattr(cache, "monotonic", lambda: now)
    calls = []

    @cache.cached_workbook(max_entries=3, ttl=60)
    def read(path, mtime_ns, size):
        calls.append((path, mtime_ns, size))
        return {"Data": pd.DataFrame({"n": [len(calls)]})}

    first, other = ("a", 10, 42), ("b", 10, 42)
    result = read(*first)
    result["Data"].loc[0, "n"] = -1
    result.clear()
    assert read(*first)["Data"].iloc[0, 0] == 1
    read(*other)
    read("a", 11, 42)
    read.clear(*first)
    assert read(*first)["Data"].iloc[0, 0] == 4
    assert read(*other)["Data"].iloc[0, 0] == 2
    now = 60
    assert read(*other)["Data"].iloc[0, 0] == 5
    assert read("a", 11, 43)["Data"].iloc[0, 0] == 6
    read.clear()
    assert read(*other)["Data"].iloc[0, 0] == 7


def test_recent_versions_win_eviction_and_failures_are_retried():
    inputs = cache.AlertInputCache[int](max_entries=2, ttl=30)
    assert inputs.get(("a",), lambda: 1) == 1
    assert inputs.get(("b",), lambda: 2) == 2
    assert inputs.get(("a",), lambda: 3) == 1
    assert inputs.get(("c",), lambda: 4) == 4
    assert inputs.get(("a",), lambda: 5) == 1
    assert inputs.get(("b",), lambda: 6) == 6

    def fail():
        raise OSError("Unavailable snapshot")

    with pytest.raises(OSError):
        inputs.get(("bad",), fail)
    assert inputs.get(("bad",), lambda: 7) == 7
    cache.clear_alert_input_caches()
    assert inputs.get(("bad",), lambda: 8) == 8


def test_concurrent_readers_share_one_load_but_receive_their_own_copies():
    inputs = cache.AlertInputCache[pd.DataFrame](max_entries=2, ttl=60)
    started, release = Event(), Event()
    calls = []

    def load():
        calls.append(1)
        started.set()
        assert release.wait(5)
        return pd.DataFrame({"projects": [11]})

    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(inputs.get, ("a",), load)
        try:
            assert started.wait(5)
            second = pool.submit(inputs.get, ("a",), load)
            other = pool.submit(inputs.get, ("b",), pd.DataFrame)
            assert other.result(timeout=3).empty
        finally:
            release.set()
        a, b = first.result(), second.result()

    assert calls == [1]
    a.loc[0, "projects"] = -1
    assert b.loc[0, "projects"] == 11


def test_refresh_during_read_does_not_repopulate_a_cleared_generation():
    inputs = cache.AlertInputCache[int](max_entries=2, ttl=60)
    started, release = Event(), Event()

    def slow():
        started.set()
        assert release.wait(5)
        return 1

    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(inputs.get, ("v",), slow)
        try:
            assert started.wait(5)
            inputs.clear("v")
            assert inputs.get(("v",), lambda: 2) == 2
        finally:
            release.set()
        assert old.result() == 1
    assert inputs.get(("v",), lambda: 3) == 2
