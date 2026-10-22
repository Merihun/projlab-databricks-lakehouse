"""Command line for the sample files. See ``python -m fernhill_lake --help``."""

from __future__ import annotations

import argparse

from fernhill_lake import data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m fernhill_lake", description="Fernhill lakehouse sample files.")
    sub = parser.add_subparsers(dest="command", required=True)
    generate = sub.add_parser("generate", help="Write the CRM change feed and the daily order files.")
    generate.add_argument("--out", default="data/landing")
    args = parser.parse_args(argv)
    counts = data.write_landing(args.out)
    print(f"{counts['cdc_events']:,} change events in {counts['cdc_files']} files under {args.out}/crm/")
    print(f"{counts['order_rows']:,} order rows in {counts['order_files']} files under {args.out}/orders/")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
