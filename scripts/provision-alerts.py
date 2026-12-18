#!/usr/bin/env python3
"""Provision or update local Kibana index-threshold alerts."""

import argparse
import json
import sys
import urllib.error
import urllib.request


CONNECTOR_NAME = "Kafka PoC local alerts"
RULE_TAG = "kafka-observability-poc"

METRICS_INDEX = "metrics-prometheusreceiver.otel-default"
LOGS_INDEX = "kafka-{environment}-*"

INVESTIGATION_URL = "http://127.0.0.1:5601/app/discover"
RUNBOOK_URL = "README.md"

ACTIVE_ACTION_GROUP = "threshold met"
RECOVERY_ACTION_GROUP = "recovered"


def alert_rules(environment: str, connector_id: str) -> list[dict]:
    definitions = [
        {
            "id": "A01",
            "name": "A01 Kafka broker unavailable",
            "severity": "Critical",
            "level": "error",
            "index": METRICS_INDEX,
            "filter": "metrics.up: *",
            "aggregation": "min",
            "field": "metrics.up",
            "comparator": "<",
            "threshold": [1],
            "window": 1,
            "group_by": "all",
            "condition": "Kafka Exporter scrape target up < 1 for 1 minute",
            "source": "OTel Prometheus receiver / Kafka Exporter",
            "runbook": "#a01---kafka-broker-unavailable",
        },
        {
            "id": "A02",
            "name": "A02 Kafka metrics missing",
            "severity": "High",
            "level": "error",
            "index": METRICS_INDEX,
            "filter": "metrics.kafka_brokers: *",
            "aggregation": "count",
            "field": None,
            "comparator": "<",
            "threshold": [1],
            "window": 1,
            "group_by": "all",
            "condition": "no kafka_brokers metric documents for 1 minute",
            "source": "Kafka Exporter metrics",
            "runbook": "#a02---telemetry-metrics-missing",
        },
        {
            "id": "A03",
            "name": "A03 Kafka consumer lag high",
            "enabled": True,
            "severity": "Warning",
            "level": "warn",
            "index": METRICS_INDEX,
            "filter": (
                'metrics.kafka_consumergroup_lag: * and '
                'attributes.consumergroup: "poc-lag-test"'
            ),
            "aggregation": "min",
            "field": "metrics.kafka_consumergroup_lag",
            "comparator": ">",
            "threshold": [1000],
            "window": 2,
            "group_by": "top",
            "term_field": "attributes.consumergroup",
            "condition": "consumer lag > 1000 for 2 minutes",
            "source": "Kafka Exporter metrics",
            "runbook": "#a03---consumer-lag-increasing",
        },
        {
            "id": "A07",
            "name": "A07 Kafka service error logs",
            "severity": "High",
            "level": "error",
            "index": LOGS_INDEX,
            "filter": (
                'service.name: "kafka" and '
                'event.dataset: "kafka.server" and '
                "message: *error*"
            ),
            "aggregation": "count",
            "field": None,
            "comparator": ">",
            "threshold": [0],
            "window": 5,
            "group_by": "all",
            "condition": "one or more Kafka service error logs in 5 minutes",
            "source": "Remote Syslog / Logstash",
            "runbook": "#a07---service-log-errors",
        },
        {
            "id": "A08",
            "name": "A08 RFC 5424 parsing failures",
            "severity": "Warning",
            "level": "warn",
            "index": LOGS_INDEX,
            "filter": 'tags: "_rfc5424_parse_failure"',
            "aggregation": "count",
            "field": None,
            "comparator": ">",
            "threshold": [4],
            "window": 5,
            "group_by": "all",
            "condition": "at least 5 RFC 5424 parse failures in 5 minutes",
            "source": "Logstash parser",
            "runbook": "#a08---rfc-5424-parsing-failures",
        },
    ]

    rules = []

    for definition in definitions:
        if not definition.get("enabled", True):
            continue

        params = {
            "index": definition["index"].format(environment=environment),
            "timeField": "@timestamp",
            "aggType": definition["aggregation"],
            "groupBy": definition["group_by"],
            "timeWindowSize": definition["window"],
            "timeWindowUnit": "m",
            "thresholdComparator": definition["comparator"],
            "threshold": definition["threshold"],
            "filterKuery": definition["filter"],
        }

        if definition["field"]:
            params["aggField"] = definition["field"]

        if definition.get("term_field"):
            params["termField"] = definition["term_field"]
            params["termSize"] = 100

        active_message = "\n".join(
            [
                (
                    f"[{definition['severity']}] "
                    f"{definition['id']} - {definition['name']}"
                ),
                f"Environment: {environment}",
                "Service: kafka",
                f"Signal source: {definition['source']}",
                f"Condition: {definition['condition']}",
                "Metric group: {{{context.group}}}",
                "Observed value: {{{context.value}}}",
                "First detected/evaluation time: {{{context.date}}}",
                "Status details: {{{context.message}}}",
                f"Investigate: {INVESTIGATION_URL}",
                f"Runbook: {RUNBOOK_URL}{definition['runbook']}",
                "Owner: TBD - assign the operational owner",
            ]
        )

        recovery_message = "\n".join(
            [
                f"[RECOVERED] {definition['id']} - {definition['name']}",
                f"Environment: {environment}",
                "Service: kafka",
                f"Signal source: {definition['source']}",
                f"Previous condition: {definition['condition']}",
                "Recovery evaluation time: {{{context.date}}}",
                "Recovery details: {{{context.message}}}",
                f"Investigate: {INVESTIGATION_URL}",
                f"Runbook: {RUNBOOK_URL}{definition['runbook']}",
                "Owner: TBD - assign the operational owner",
            ]
        )

        rules.append(
            {
                "name": definition["name"],
                "consumer": "alerts",
                "rule_type_id": ".index-threshold",
                "schedule": {"interval": "1m"},
                "params": params,
                "actions": [
                    {
                        "group": ACTIVE_ACTION_GROUP,
                        "id": connector_id,
                        "params": {
                            "level": definition["level"],
                            "message": active_message,
                        },
                        "frequency": {
                            "notify_when": "onActionGroupChange",
                            "summary": False,
                        },
                    },
                    {
                        "group": RECOVERY_ACTION_GROUP,
                        "id": connector_id,
                        "params": {
                            "level": "info",
                            "message": recovery_message,
                        },
                        "frequency": {
                            "notify_when": "onActionGroupChange",
                            "summary": False,
                        },
                    },
                ],
                "tags": [
                    RULE_TAG,
                    definition["id"],
                    f"environment:{environment}",
                ],
            }
        )

    return rules


def api_request(
    base_url: str,
    path: str,
    method: str = "GET",
    payload: dict | None = None,
):
    data = None if payload is None else json.dumps(payload).encode("utf-8")

    request = urllib.request.Request(
        f"{base_url.rstrip('/')}{path}",
        data=data,
        headers={
            "kbn-xsrf": "true",
            **(
                {"Content-Type": "application/json"}
                if data is not None
                else {}
            ),
        },
        method=method,
    )

    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            response_body = response.read()

            if not response_body:
                return {}

            return json.loads(response_body.decode("utf-8"))

    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")

        raise RuntimeError(
            f"Kibana API {method} {path} failed "
            f"with HTTP {error.code}: {detail}"
        ) from error

    except (urllib.error.URLError, TimeoutError) as error:
        raise RuntimeError(
            f"Kibana API request failed ({path}): {error}"
        ) from error


def update_payload(rule: dict) -> dict:
    """
    The update API does not need immutable creation properties such as
    rule_type_id and consumer.
    """
    return {
        "name": rule["name"],
        "tags": rule["tags"],
        "schedule": rule["schedule"],
        "params": rule["params"],
        "actions": rule["actions"],
    }


def provision(
    base_url: str,
    environment: str,
    update_existing: bool,
) -> None:
    connectors = api_request(
        base_url,
        "/api/actions/connectors",
    )

    connector = next(
        (
            item
            for item in connectors
            if item.get("name") == CONNECTOR_NAME
            and item.get("connector_type_id") == ".server-log"
        ),
        None,
    )

    if connector is None:
        connector = api_request(
            base_url,
            "/api/actions/connector",
            method="POST",
            payload={
                "name": CONNECTOR_NAME,
                "connector_type_id": ".server-log",
                "config": {},
                "secrets": {},
            },
        )

        print(
            f"Created local server-log connector: {CONNECTOR_NAME}"
        )
    else:
        print(
            f"Using existing connector: {CONNECTOR_NAME}"
        )

    existing = api_request(
        base_url,
        (
            "/api/alerting/rules/_find"
            "?per_page=100"
            "&sort_field=name"
            "&sort_order=asc"
        ),
    )

    existing_by_name = {
        item.get("name"): item
        for item in existing.get("data", [])
        if RULE_TAG in item.get("tags", [])
    }

    for rule in alert_rules(environment, connector["id"]):
        existing_rule = existing_by_name.get(rule["name"])

        if existing_rule is None:
            api_request(
                base_url,
                "/api/alerting/rule",
                method="POST",
                payload=rule,
            )

            print(f"Created: {rule['name']}")
            continue

        if not update_existing:
            print(
                f"Already exists; left unchanged: {rule['name']}"
            )
            continue

        rule_id = existing_rule.get("id")

        if not rule_id:
            raise RuntimeError(
                f"Existing rule has no ID: {rule['name']}"
            )

        api_request(
            base_url,
            f"/api/alerting/rule/{rule_id}",
            method="PUT",
            payload=update_payload(rule),
        )

        print(f"Updated: {rule['name']}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--kibana-url",
        default="http://127.0.0.1:5601",
        help="Kibana base URL",
    )

    parser.add_argument(
        "--environment",
        default="dev",
        help=(
            "Environment included in notifications and log index "
            "(default: dev)"
        ),
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print rule payloads without contacting Kibana",
    )

    parser.add_argument(
        "--update-existing",
        action="store_true",
        help=(
            "Update existing PoC rules instead of leaving them unchanged"
        ),
    )

    args = parser.parse_args()

    if not args.environment.strip():
        parser.error("--environment must not be empty")

    if args.dry_run:
        print(
            json.dumps(
                alert_rules(
                    args.environment,
                    "DRY_RUN_CONNECTOR_ID",
                ),
                indent=2,
            )
        )
        return 0

    try:
        provision(
            args.kibana_url,
            args.environment,
            args.update_existing,
        )

    except (RuntimeError, KeyError) as error:
        print(error, file=sys.stderr)
        return 1

    print(
        "Alert provisioning complete. "
        "Notifications are written to Kibana's server log only."
    )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())