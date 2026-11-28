"""Run pipeline steps without Airflow (debugging, one-off backfills):

    python -m neows backfill --start 2024-01-01 [--end 2024-12-31]
    python -m neows orbits
    python -m neows geo
    python -m neows export
    python -m neows status [--start 2024-01-01]

Configuration comes from the same environment variables the DAGs use (see .env.example).
"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from neows import pipeline
from neows.config import load_settings
from neows.warehouse import get_warehouse


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="neows", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    bf = sub.add_parser("backfill", help="extract + load every complete Monday-aligned week")
    bf.add_argument("--start", type=date.fromisoformat, required=True)
    bf.add_argument("--end", type=date.fromisoformat, default=date.today())
    bf.add_argument(
        "--skip-existing", action="store_true", help="reuse raw files already in the lake"
    )
    sub.add_parser("orbits")
    sub.add_parser("geo")
    sub.add_parser("export")
    st = sub.add_parser("status", help="show backfill progress (lake files vs warehouse rows)")
    st.add_argument("--start", type=date.fromisoformat, default=date(2024, 1, 1))
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.WARNING if args.cmd == "status" else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    settings = load_settings()
    wh = get_warehouse(settings)

    if args.cmd == "backfill":
        from neows import lake

        for week in pipeline.expected_weeks(args.start, args.end):
            if not (args.skip_existing and lake.exists(settings.lake_uri, lake.feed_key(week))):
                pipeline.extract_week(week, settings)
            print(week, pipeline.load_week(week, settings, wh))
    elif args.cmd == "orbits":
        print("orbit rows:", pipeline.refresh_orbits(settings=settings, wh=wh))
    elif args.cmd == "geo":
        print("geo rows:", pipeline.compute_geo_points(settings, wh))
    elif args.cmd == "status":
        print(pipeline.format_status(pipeline.status(args.start, settings=settings, wh=wh)))
    elif args.cmd == "export":
        print("exported rows:", pipeline.export_viz(settings, wh))


if __name__ == "__main__":
    main()
