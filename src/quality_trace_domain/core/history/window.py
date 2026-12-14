"""Constrain public events on the display axis; capability events belong to Sunday."""

from datetime import date


def _day(row):
    stamp = row.get("occurred_at") or row["period"]
    if "-W" in stamp:
        year, week = stamp.split("-W")
        return date.fromisocalendar(int(year), int(week), 7).isoformat()
    return date.fromisoformat(stamp[:10]).isoformat()


def select_window(result, start, end):
    windows = result.get("windows", result.get("coverage", []))
    gaps = result.get("gaps", [])
    rows = result["matches"]
    status = result["status"]
    if start is None and end is None:
        return status, windows, gaps, rows
    first, last = (start or date.min).isoformat(), (end or date.max).isoformat()

    def clip(items):
        return [[max(first, a), min(last, b)] for a, b in items if first <= b and last >= a]

    rows = [row for row in rows if first <= _day(row) <= last]
    if status == "hit" and not rows:
        status = "no_match"
    if windows and not clip(windows) and not rows and status == "no_match":
        status = "partial"
    return status, clip(windows), clip(gaps), rows
