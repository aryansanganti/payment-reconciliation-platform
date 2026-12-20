"""Administrative commands for the ledger."""

import argparse
from contextlib import closing
from datetime import date

from payment.store import backfill_day, connect, initialize, refresh_due


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init")
    commands.add_parser("refresh")
    commands.add_parser("consume")
    demo = commands.add_parser("demo")
    demo.add_argument("phase", choices=["initial", "late"], nargs="?", default="initial")
    backfill = commands.add_parser("backfill")
    backfill.add_argument("date", type=date.fromisoformat, help="UTC event date (YYYY-MM-DD)")
    args = parser.parse_args()
    if args.command in {"consume", "demo"}:
        from payment.demo import demo_events
        from payment.kafka_io import consume, publish

        if args.command == "consume":
            consume()
        else:
            events = demo_events(args.phase)
            publish(events)
            print(f"Published {len(events)} synthetic events")
        return
    with closing(connect()) as conn:
        if args.command == "init":
            initialize(conn)
        elif args.command == "refresh":
            print(f"Rechecked {refresh_due(conn)} transactions")
        else:
            print(f"Rebuilt {backfill_day(conn, args.date)} transactions")


if __name__ == "__main__":
    main()
