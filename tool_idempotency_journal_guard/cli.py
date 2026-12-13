"""CLI entrypoint for Tool Idempotency Journal Guard."""
import argparse
import json
import sys
from typing import List, Optional

from .core import IdempotencyError, IdempotencyGuard


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tool-idempotency-journal-guard",
        description="Acquire idempotency leases, commit tool results, and inspect replay state.",
    )
    parser.add_argument("--journal-file", required=True, help="Path to JSON journal store")
    sub = parser.add_subparsers(dest="action", required=True)

    acq = sub.add_parser("acquire")
    acq.add_argument("--tool", required=True)
    acq.add_argument("--args-json", required=True)
    acq.add_argument("--caller", default="cli")
    acq.add_argument("--now", type=float, default=0.0)
    acq.add_argument("--key", default=None)

    com = sub.add_parser("commit")
    com.add_argument("--key", required=True)
    com.add_argument("--lease-token", required=True)
    com.add_argument("--result-json", required=True)
    com.add_argument("--now", type=float, default=0.0)

    prn = sub.add_parser("prune")
    prn.add_argument("--now", type=float, required=True)

    args = parser.parse_args(argv)
    try:
        guard = IdempotencyGuard(journal_path=args.journal_file)
        if args.action == "acquire":
            parsed_args = json.loads(args.args_json)
            dec = guard.acquire_or_replay(
                args.tool, parsed_args, args.caller, args.now, explicit_key=args.key
            )
            print(json.dumps(dec.to_dict(), indent=2))
            return 0
        if args.action == "commit":
            res = json.loads(args.result_json)
            entry = guard.commit_success(args.key, args.lease_token, res, args.now)
            print(json.dumps(entry.to_dict(), indent=2))
            return 0
        if args.action == "prune":
            removed = guard.prune_expired(args.now)
            print(json.dumps({"pruned": removed}, indent=2))
            return 0
        return 1
    except (IdempotencyError, OSError, ValueError) as exc:
        print(json.dumps({"status": "error", "error": str(exc)}, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
