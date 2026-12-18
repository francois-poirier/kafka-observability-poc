#!/usr/bin/env node
/*
 * Runs the whole PoC end to end and validates every alert lifecycle.
 *
 * Starts the stack, runs the Avro, log and metric checks, provisions the Kibana
 * alert rules, injects controlled faults and verifies that each alert becomes
 * ACTIVE and then RECOVERED (read from Kibana's server-log connector output).
 * Results are written to evidence/14-automated-run/.
 *
 * Usage: node scripts/run-poc.mjs [--engine podman|docker] [--skip-alerts]
 *                                 [--teardown] [--alert-timeout-minutes 15]
 * Requires Node.js 18+ and Podman or Docker with Compose.
 */
import { spawnSync } from "node:child_process";
import { appendFileSync, copyFileSync, existsSync, mkdirSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const args = process.argv.slice(2);
const option = (name, fallback) => {
  const index = args.indexOf(`--${name}`);
  return index >= 0 ? args[index + 1] : fallback;
};
const engine = option("engine", "podman");
const skipAlerts = args.includes("--skip-alerts");
const teardown = args.includes("--teardown");
const alertTimeoutMs = Number(option("alert-timeout-minutes", "15")) * 60_000;

process.chdir(resolve(dirname(fileURLToPath(import.meta.url)), ".."));
const outDir = "evidence/14-automated-run";
mkdirSync(join(outDir, "alerts"), { recursive: true });
const summary = join(outDir, "summary.txt");
writeFileSync(summary, `Automated PoC run - ${new Date().toISOString()}\n`);
const results = {};

const sleep = (ms) => new Promise((done) => setTimeout(done, ms));
const log = (message) => {
  const line = `[${new Date().toTimeString().slice(0, 8)}] ${message}`;
  console.log(line);
  appendFileSync(summary, `${line}\n`);
};

function run(commandArgs, { allowFailure = false } = {}) {
  const result = spawnSync(engine, commandArgs, { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 });
  const output = `${result.stdout ?? ""}${result.stderr ?? ""}`;
  if (result.status !== 0 && !allowFailure) {
    throw new Error(`${engine} ${commandArgs.join(" ")} failed (${result.status}):\n${output}`);
  }
  return output;
}

const tool = (script, scriptArgs = []) => {
  const output = run(["compose", "--profile", "tools", "run", "--rm", "tools", `/app/${script}`, ...scriptArgs]);
  console.log(output.trimEnd().replace(/^/gm, "    "));
  return output;
};

async function waitUntil(what, condition, timeoutMs, intervalMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (condition()) return;
    await sleep(intervalMs);
  }
  throw new Error(`Timed out waiting for: ${what}`);
}

const save = (name, content) => writeFileSync(join(outDir, name), content);
const since = () => new Date().toISOString().replace(/\.\d+Z$/, "Z");
const inspect = (name, format) => run(["inspect", name, "--format", format], { allowFailure: true }).trim();

function alertLines(sinceTime) {
  return run(["logs", "poc-kibana", "--since", sinceTime], { allowFailure: true })
    .split(/\r?\n/)
    .filter((line) => line.includes("plugins.actions.server-log"));
}

function alertState(lines, id) {
  const active = lines.findIndex((line) => new RegExp(`\\[(Critical|High|Warning)\\] ${id} - `).test(line));
  const recovered = active < 0
    ? -1
    : lines.findIndex((line, index) => index > active && new RegExp(`\\[RECOVERED\\] ${id} - `).test(line));
  return {
    active: active >= 0,
    recovered: recovered >= 0,
    activeLine: active >= 0 ? lines[active] : null,
    recoveredLine: recovered >= 0 ? lines[recovered] : null,
  };
}

async function waitAlerts(ids, sinceTime, onAllActive) {
  const deadline = Date.now() + alertTimeoutMs;
  const states = {};
  let activeHandled = false;
  while (Date.now() < deadline) {
    const lines = alertLines(sinceTime);
    for (const id of ids) states[id] = alertState(lines, id);
    if (!activeHandled && ids.every((id) => states[id].active)) {
      activeHandled = true;
      log(`ACTIVE observed for: ${ids.join(", ")}`);
      onAllActive?.();
    }
    if (ids.every((id) => states[id].recovered)) break;
    await sleep(15000);
  }
  for (const id of ids) {
    const state = states[id];
    const passed = state.active && state.recovered;
    results[id] = `${passed ? "PASS" : "FAIL"} (active=${state.active}, recovered=${state.recovered})`;
    log(`${id} : ${results[id]}`);
    if (state.activeLine) save(`alerts/${id}-active.txt`, `${state.activeLine}\n`);
    if (state.recoveredLine) save(`alerts/${id}-recovered.txt`, `${state.recoveredLine}\n`);
  }
}

const ensureRunning = (name) => {
  if (inspect(name, "{{.State.Running}}") !== "true") run(["start", name]);
};

try {
  log("Preparing environment");
  if (!existsSync(".env")) {
    copyFileSync(".env.example", ".env");
    log("Created .env from .env.example");
  }

  log("Starting the stack (first run pulls images; this can take several minutes)");
  run(["compose", "up", "-d", "--build"]);
  run(["compose", "--profile", "tools", "build", "tools"]);

  log("Waiting for containers to become healthy");
  for (const name of ["poc-kafka", "poc-karapace", "poc-elasticsearch", "poc-kibana"]) {
    await waitUntil(`${name} healthy`, () => inspect(name, "{{.State.Health.Status}}") === "healthy", 600_000);
  }
  save("containers.txt", run(["compose", "ps"]));
  results["Stack health"] = "PASS";

  log("Avro round trip and FULL compatibility check");
  const avro = run(["compose", "--profile", "kafka-smoke", "run", "--rm", "avro-smoke"]);
  save("avro-smoke.txt", avro);
  results["Avro/Karapace"] = avro.includes("checks passed") ? "PASS" : "FAIL";

  log("Log pipeline: 100 events plus 1 malformed event");
  const generated = tool("generate-syslog.py", ["100", "--host", "logstash", "--malformed-count", "1"]);
  const runId = generated.match(/run_id=(\S+)/)[1];
  save("log-validation.txt", tool("validate.py", [runId, "--expected", "101", "--url", "http://elasticsearch:9200", "--expect-parse-failures"]));
  results["Log ingestion"] = "PASS";

  log("Metric pipeline");
  save("metric-validation.txt", tool("validate-metrics.py", ["--url", "http://elasticsearch:9200"]));
  results["Metric ingestion"] = "PASS";

  if (!skipAlerts) {
    log("Provisioning Kibana alert rules");
    save("alert-provisioning.txt", tool("provision-alerts.py", ["--kibana-url", "http://kibana:5601", "--update-existing"]));
    await sleep(90_000); // let every rule evaluate once against healthy data

    log("Group 1: A07 (error log), A08 (5 parse failures), A03 (consumer lag)");
    let start = since();
    run(["compose", "--profile", "lag-test", "up", "-d", "lag-consumer"]);
    await sleep(15_000);
    tool("generate-syslog.py", ["10", "--host", "logstash", "--include-error", "--malformed-count", "5"]);
    run(["compose", "--profile", "lag-test", "run", "--rm", "lag-producer"]);
    await waitAlerts(["A07", "A08", "A03"], start);

    log("Group 2: A02 (stop the OpenTelemetry Collector)");
    start = since();
    run(["stop", "poc-otel-collector"]);
    await waitAlerts(["A02"], start, () => { run(["start", "poc-otel-collector"]); log("Collector restarted"); });
    ensureRunning("poc-otel-collector");

    log("Group 3: A01 (stop Kafka Exporter so the scrape target is down)");
    start = since();
    run(["stop", "poc-kafka-exporter"]);
    await waitAlerts(["A01"], start, () => { run(["start", "poc-kafka-exporter"]); log("Kafka Exporter restarted"); });
    ensureRunning("poc-kafka-exporter");

    run(["compose", "--profile", "lag-test", "stop", "lag-consumer"]);
  }
} catch (error) {
  log(`ERROR: ${error.message}`);
  results["Run"] = "FAIL";
} finally {
  log("Results");
  for (const [name, verdict] of Object.entries(results)) log(`${name.padEnd(18)} ${verdict}`);
  if (teardown) run(["compose", "--profile", "lag-test", "--profile", "tools", "down", "-v"], { allowFailure: true });
}

process.exit(Object.values(results).some((verdict) => verdict.startsWith("FAIL")) ? 1 : 0);
