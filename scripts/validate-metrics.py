#!/usr/bin/env python3
"""Check that Kafka Exporter metrics are being indexed in Elasticsearch."""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

METRICS_INDEX = "metrics-prometheusreceiver.otel-default"
REQUIRED_FIELDS = ["metrics.up", "metrics.kafka_brokers"]


def count_recent(url: str, field: str, minutes: int) -> int:
    query = {
        "query": {
            "bool": {
                "filter": [
                    {"exists": {"field": field}},
                    {"range": {"@timestamp": {"gte": f"now-{minutes}m"}}},
                ]
            }
        }
    }
    request = urllib.request.Request(
        f"{url}/{METRICS_INDEX}/_count",
        data=json.dumps(query).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return int(json.load(response)["count"])
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return 0
        raise RuntimeError(f"Elasticsearch returned HTTP {error.code}") from error
    except (urllib.error.URLError, TimeoutError) as error:
        raise RuntimeError(f"Elasticsearch request failed: {error}") from error


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:9200")
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--window", type=int, default=5, help="minutes of data to inspect")
    args = parser.parse_args()

    deadline = time.monotonic() + args.timeout
    counts: dict[str, int] = {}
    while True:
        counts = {field: count_recent(args.url, field, args.window) for field in REQUIRED_FIELDS}
        if all(counts.values()) or time.monotonic() >= deadline:
            break
        time.sleep(5)

    for field, count in counts.items():
        print(f"{field}: {count} document(s) in the last {args.window} minute(s)")
    if not all(counts.values()):
        print("Metrics validation failed.", file=sys.stderr)
        return 1
    print("Metrics validation passed.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as error:
        print(error, file=sys.stderr)
        raise SystemExit(1) from error
