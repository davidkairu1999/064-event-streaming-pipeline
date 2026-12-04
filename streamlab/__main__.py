"""Fixed project streaming commands; local storage operations are independently usable."""

import argparse
import json
import sys

from .core import (
    MAX_DELIVERY_BYTES,
    StreamError,
    initialize,
    process,
    read_events,
    read_file,
    status,
)
from .transport import consume, ensure_topic, publish


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "status", "process", "topic", "produce", "consume"):
        command = commands.add_parser(name)
        if name in ("init", "status", "process", "consume"):
            command.add_argument("--db", required=True)
        if name not in ("init", "status"):
            command.add_argument("--topic", required=True)
        if name == "process":
            command.add_argument("--partition", type=int, required=True)
            command.add_argument("--offset", type=int, required=True)
            command.add_argument("--event", required=True)
            command.add_argument("--key", required=True)
        if name == "produce":
            command.add_argument("--input", required=True)
        if name == "consume":
            command.add_argument("--group", required=True)
            command.add_argument("--max-records", type=int, required=True)
            command.add_argument("--timeout", type=int, default=30)
            command.add_argument("--max-invalid", type=int, default=10)
            command.add_argument("--fail-before-commit", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.command == "init":
            result = initialize(args.db)
        elif args.command == "status":
            result = status(args.db)
        elif args.command == "process":
            payload = read_file(args.event, MAX_DELIVERY_BYTES, args.db)
            result = process(
                args.db, args.topic, args.partition, args.offset, payload, args.key.encode()
            )
        elif args.command == "topic":
            result = ensure_topic(args.topic)
        elif args.command == "produce":
            events = read_events(args.input)
            result = {"deliveries": publish(events, args.topic)}
        else:
            result = consume(
                args.db,
                args.topic,
                args.group,
                args.max_records,
                args.timeout,
                args.fail_before_commit,
                args.max_invalid,
            )
    except (StreamError, OSError, ValueError, UnicodeError, RecursionError) as exc:
        message = str(exc) if isinstance(exc, StreamError) else "invalid input file"
        print(json.dumps({"error": message}, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 1 if isinstance(result, dict) and result.get("stop_reason") == "invalid_limit" else 0


if __name__ == "__main__":
    raise SystemExit(main())
