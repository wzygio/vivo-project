"""Refresh the local IQC Glass index using the Yield source. No alert or database writes."""

import argparse
from datetime import date, datetime
from zoneinfo import ZoneInfo

from src.quality_trace_domain.composition import refresh_evaporation_batches
from src.shared_kernel.config import ConfigLoader


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product", action="append", help="Repeat to narrow the enabled product set")
    parser.add_argument("--start", type=date.fromisoformat, help="Included, default 365 days through end")
    parser.add_argument(
        "--end", type=date.fromisoformat, default=datetime.now(ZoneInfo("Asia/Shanghai")).date()
    )
    args = parser.parse_args()
    enabled = ConfigLoader.get_enabled_products(strict=True)
    products = tuple(dict.fromkeys(args.product or enabled))
    if not products or set(products) - set(enabled):
        parser.error("Product not enabled")
    if args.start and args.start > args.end:
        parser.error("Invalid date window")
    try:
        counts = refresh_evaporation_batches(products, args.end, start=args.start)
    except Exception as exc:  # noqa: BLE001 - never expose driver diagnostics on the CLI
        print("Glass index refresh failed:", type(exc).__name__)
        return 1
    for product, count in counts.items():
        detail = "manual index retained" if count is None else f"{count} Glass" if count else "no source rows"
        print(product, detail)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
