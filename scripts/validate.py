#!/usr/bin/env python3
"""Check local Elasticsearch for the generated RFC 5424 events."""

import argparse
import json
import math
import sys
import time
import urllib.error
import urllib.request


def request_json(url: str, payload: dict | None = None) -> dict:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"} if data is not None else {},
        method="GET" if data is None else "POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)
    except (urllib.error.URLError, TimeoutError) as error:
        raise RuntimeError(f"Elasticsearch request failed ({url}): {error}") from error


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id", help="run_id printed by generate-syslog.py")
    parser.add_argument("--expected", type=int, default=10)
    parser.add_argument("--url", default="http://127.0.0.1:9200")
    parser.add_argument("--timeout", type=int, default=60)
    parser.add_argument(
        "--expect-parse-failures",
        action="store_true",
        help="fail unless at least one retained event has the RFC 5424 parse-failure tag",
    )
    args = parser.parse_args()
    if args.expected < 1:
        parser.error("--expected must be at least 1")
    if args.timeout < 1:
        parser.error("--timeout must be at least 1")

    health = request_json(f"{args.url}/_cluster/health")
    if health.get("status") == "red":
        print("Elasticsearch cluster health is red", file=sys.stderr)
        return 1

    query = {
        "size": min(args.expected + 1, 1000),
        "query": {"term": {"labels.poc_run.keyword": args.run_id}},
        "_source": ["tags", "event.original", "message", "event.dataset"],
    }
    deadline = time.monotonic() + args.timeout
    hits: list[dict] = []
    while time.monotonic() < deadline:
        result = request_json(f"{args.url}/kafka-*/_search", query)
        hits = result.get("hits", {}).get("hits", [])
        if len(hits) >= args.expected:
            break
        time.sleep(2)

    parse_failures = sum(
        "_rfc5424_parse_failure" in hit.get("_source", {}).get("tags", [])
        for hit in hits
    )
    missing_original = sum(
        not hit.get("_source", {}).get("event", {}).get("original")
        for hit in hits
    )
    parsed = len(hits) - parse_failures
    minimum = math.ceil(args.expected * 0.95)
    print(
        f"Found {len(hits)}/{args.expected} events; "
        f"{parsed} parsed, {parse_failures} parse failures, "
        f"{missing_original} missing original messages "
        f"(minimum passing count: {minimum})."
    )
    if (
        len(hits) < args.expected
        or parsed < minimum
        or missing_original
        or (args.expect_parse_failures and parse_failures == 0)
    ):
        print("Log validation failed.", file=sys.stderr)
        return 1
    print("Log validation passed.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as error:
        print(error, file=sys.stderr)
        raise SystemExit(1) from error
