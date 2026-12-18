# Kafka Observability PoC

A local, reproducible observability stack for Apache Kafka. It demonstrates Kafka metrics and RFC 5424 log collection, Avro schema validation, alert lifecycles, and recovery after component restarts.

## What it includes

- Apache Kafka with Kafka Exporter for Prometheus metrics.
- Karapace Schema Registry for Avro serialization and compatibility checks.
- OpenTelemetry Collector, Logstash, Elasticsearch, and Kibana.
- Python scripts for Avro smoke tests, synthetic syslog, consumer-lag tests, alert provisioning, and validation.
- Captured example output in `evidence/`.

The local stack is for development and testing only. Elasticsearch security is disabled in this configuration; do not expose it or reuse these settings as a production deployment.

## Architecture

![Kafka observability architecture](architecture.svg)

Kafka metrics flow through Kafka Exporter and the OpenTelemetry Collector to Elasticsearch. RFC 5424 test events flow through Logstash to Elasticsearch. Kibana provides search and local alerting.

The default setup uses a local Kafka broker. An optional `remote-metrics` Compose profile can scrape a Prometheus-compatible endpoint for a remote Kafka deployment.

## Requirements

- Podman with `podman compose`, or Docker with Compose.
- Node.js 18+ only for the optional end-to-end runner. The Python scripts run in the `tools` container, so no host Python is needed.

## Start the local stack

```sh
cp .env.example .env
podman compose up -d --build
podman compose ps
```

For Docker, replace `podman compose` with `docker compose`.

## Full automated run

```sh
node scripts/run-poc.mjs            # add --engine docker, --skip-alerts or --teardown if needed
```

It starts the stack, runs the Avro, log and metric checks, provisions the alert rules, injects a fault for each alert and verifies that it becomes ACTIVE and then RECOVERED. It takes about 15 minutes. Results go to `evidence/14-automated-run/`.

Useful local endpoints:

| Component | URL |
|---|---|
| Kafka | `localhost:9092` |
| Karapace Schema Registry | `http://localhost:8081` |
| Kafka Exporter | `http://localhost:9308/metrics` |
| Elasticsearch | `http://localhost:9200` |
| Kibana | `http://localhost:5601` |

## Run the examples

Run the Avro produce/consume and schema-compatibility check:

```sh
podman compose --profile kafka-smoke run --rm avro-smoke
```

Send sample logs and validate their ingestion:

```sh
T="podman compose --profile tools run --rm tools"
$T /app/generate-syslog.py 10 --host logstash --include-error --malformed-count 5
$T /app/validate.py <run_id> --expected 16 --url http://elasticsearch:9200 --expect-parse-failures
$T /app/validate-metrics.py --url http://elasticsearch:9200
```

Use the `run_id` printed by the log generator. The expected count includes the requested normal, error, and malformed events.

Provision local Kibana alert rules:

```sh
$T /app/provision-alerts.py --kibana-url http://kibana:5601 --dry-run
$T /app/provision-alerts.py --kibana-url http://kibana:5601
```

The local rules cover broker availability (`A01`), missing metrics (`A02`), consumer lag (`A03`), service errors (`A07`), and RFC 5424 parsing failures (`A08`). Their thresholds are examples for this test stack, not production recommendations.

### A01 - Kafka broker unavailable

Checks that the Kafka Exporter scrape target remains available.

### A02 - Telemetry metrics missing

Checks that Kafka broker metrics continue to arrive.

### A03 - Consumer lag increasing

Detects a test consumer group exceeding the configured lag threshold.

### A07 - Service log errors

Detects representative Kafka error events in the ingested logs.

### A08 - RFC 5424 parsing failures

Detects events that Logstash could not parse as RFC 5424.

Run the consumer-lag example:

```sh
podman compose --profile lag-test up -d lag-consumer
podman compose --profile lag-test run --rm lag-producer
```

Stop the stack with `podman compose down`. To also remove its Elasticsearch data, use `podman compose down -v`.

## Scrape a remote Prometheus endpoint

The optional `remote-metrics` profile uses the generic settings in `.env` and `otel/config.yaml`. Set `PROMETHEUS_HOST`, `PROMETHEUS_PORT`, `PROMETHEUS_USERNAME`, `PROMETHEUS_PASSWORD`, `KAFKA_CLUSTER`, and `KAFKA_SERVICE` for the target. Provide its trusted CA certificate at `certs/prometheus-ca.pem`, then run:

```sh
podman compose --profile remote-metrics up -d
```

TLS verification is enabled. Keep credentials and certificates out of version control; `.env` and certificate files are ignored by Git.

## Configuration and evidence

- `.env.example` contains local image and remote Prometheus settings.
- `compose.yaml` defines the stack and optional test/metrics profiles.
- `otel/` and `logstash/` contain telemetry pipelines.
- `scripts/` contains test and operations helpers.
- `evidence/` contains representative outputs from local validation.

For alert definitions and result examples, see `scripts/provision-alerts.py` and `evidence/14-automated-run/alerts/`.
