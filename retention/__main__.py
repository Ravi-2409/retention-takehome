"""python -m retention serve | derive | reconcile | reset"""
import argparse
import json
import sys

import psycopg

from . import db, derive, reconcile


def main():
    ap = argparse.ArgumentParser(prog="python -m retention")
    sub = ap.add_subparsers(dest="command", required=True)
    p = sub.add_parser("serve", help="run the webhook endpoint (POST /webhook)")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    sub.add_parser("derive", help="rebuild the derived tables from raw events")
    p = sub.add_parser("reconcile", help="check raw vs --truth and derived vs raw; exit 1 on any failure")
    p.add_argument("--truth-file", help="saved output of generate_events.py --truth (default: run it)")
    p.add_argument("--state-dir", default=".", help="where generate_events.py was run (default: here)")
    p.add_argument("--seed", type=int, help="default: the seed of the run in progress")
    p = sub.add_parser("reset", help="delete all data, raw events included")
    p.add_argument("--yes", action="store_true", required=True, help="confirm")
    args = ap.parse_args()

    if args.command == "serve":
        import uvicorn
        uvicorn.run("retention.ingest:app", host=args.host, port=args.port, access_log=False)
    elif args.command == "derive":
        print(json.dumps(derive.run(), indent=2))
    elif args.command == "reconcile":
        sys.exit(0 if reconcile.run(args.truth_file, args.state_dir, args.seed) else 1)
    elif args.command == "reset":
        db.reset()
        print("database emptied; run `python generate_events.py --reset` too")


if __name__ == "__main__":
    try:
        main()
    except psycopg.OperationalError as err:
        sys.exit(f"database error: {err}")
