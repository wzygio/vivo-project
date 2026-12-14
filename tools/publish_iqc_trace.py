"""Publish a verified product-specific mapping from offline CSV extracts."""

import argparse
import csv
from pathlib import Path

from src.iqc_domain.infrastructure.trace.index import index_path, publish
from src.shared_kernel.config import ConfigLoader


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        for i, row in enumerate(csv.DictReader(f)):
            if i >= 500000:
                raise ValueError("Too many rows")
            yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product", required=True)
    parser.add_argument("--glass", type=Path, required=True)
    parser.add_argument("--materials", type=Path)
    args = parser.parse_args()
    if args.product not in ConfigLoader.get_enabled_products(strict=True):
        parser.error("Product not enabled")
    count = publish(
        index_path(args.product),
        args.product,
        rows(args.glass),
        rows(args.materials) if args.materials else (),
    )
    print("Published Glass keys:", count)


if __name__ == "__main__":
    main()
