/** Bounded real Docker benchmark. Requires the local integration stack and npm install.
 * node tests/performance/run_pipeline_benchmark.mjs [--events 100] [--output path.json]
 * Synthetic quotes use a separate topic, Mongo database and object-store prefix.
 */
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdir, writeFile } from "node:fs/promises";
import { resolve, dirname } from "node:path";
import { pathToFileURL } from "node:url";
import { MongoClient } from "mongodb";

const execute = promisify(execFile);
const pause = (ms) => new Promise((r) => setTimeout(r, ms));
const root = resolve(import.meta.dirname, "../..");

export function distribution(values) {
  if (!values.length) return { samples: 0, p50_ms: null, p95_ms: null, max_ms: null };
  const sorted = [...values].sort((a, b) => a - b);
  const quantile = (q) => sorted[Math.max(0, Math.ceil(q * sorted.length) - 1)];
  return { samples: values.length, p50_ms: quantile(0.5), p95_ms: quantile(0.95), max_ms: sorted.at(-1) };
}

export function streamingLag(progress, partitions, now = Date.now()) {
  const ends = new Map(partitions.map((p) => [`${p.topic}|${p.partition}`, p]));
  return progress.map(({ progress: item }) => ({
    query: item.query_name, progress_age_seconds: (now - +new Date(item.timestamp)) / 1000,
    partitions: (item.sources ?? []).flatMap((source) => {
      const offsets = JSON.parse(source.end_offset ?? "null");
      return Object.entries(offsets ?? {}).flatMap(([topic, values]) =>
        Object.entries(values).map(([partition, offset]) => {
          const high = ends.get(`${topic}|${partition}`)?.log_end_offset;
          return { topic, partition: Number(partition), processed_end_offset: offset,
            log_end_offset: high ?? null, lag: high === undefined ? null : Math.max(0, high - offset) };
        }));
    }),
  }));
}

async function docker(args, timeout = 120000) {
  const { stdout } = await execute("docker", args, { cwd: root, timeout, maxBuffer: 16 * 1024 * 1024 });
  return stdout.trim();
}

async function httpSamples(url, count) {
  const samples = [], statuses = {};
  // First hit is recorded separately because Vite compiles routes on demand.
  let coldMs;
  for (let i = 0; i <= count; i++) {
    const start = performance.now();
    const response = await fetch(url, { signal: AbortSignal.timeout(60000) });
    await response.arrayBuffer();
    const ms = performance.now() - start;
    if (i === 0) coldMs = ms;
    else { samples.push(ms); statuses[response.status] = (statuses[response.status] ?? 0) + 1; }
  }
  return { url, cold_ms: coldMs, ...distribution(samples), statuses };
}

async function mongoSnapshot(db, count = 100) {
  const collections = {};
  for (const { name } of await db.listCollections({}, { nameOnly: true }).toArray()) {
    collections[name] = await db.collection(name).countDocuments();
  }
  const ping = [], latest = [];
  for (let i = 0; i < count; i++) {
    let start = performance.now();
    await db.command({ ping: 1 });
    ping.push(performance.now() - start);
    start = performance.now();
    await db.collection("latest_market_metrics").find({}).toArray();
    latest.push(performance.now() - start);
  }
  const progress = await db.collection("pipeline_quality_metrics").aggregate([
    { $match: { kind: "progress" } }, { $sort: { timestamp: -1 } },
    { $group: { _id: "$query_name", progress: { $first: "$$ROOT" } } },
  ]).toArray();
  return { collections, ping: distribution(ping), latest_query: distribution(latest), progress };
}

async function main() {
  const args = process.argv.slice(2);
  const option = (key, fallback) => args.includes(key) ? args[args.indexOf(key) + 1] : fallback;
  const count = Number(option("--events", "100"));
  if (!Number.isInteger(count) || count < 1 || count > 1000) throw new Error("--events must be 1..1000");
  const runId = `perf-${new Date().toISOString().replace(/[-:.]/g, "")}`;
  const output = resolve(option("--output", `docs/evidence/${runId}.json`));
  const network = "finsight-data-integration_default";
  const topic = runId, group = `${runId}-bronze`, database = runId.replaceAll("-", "_");
  const base = `s3://fin-sight/benchmarks/${runId}`;
  const gatewayName = `${runId}-gateway`, streamName = `${runId}-stream`;
  const report = { run_id: runId, measured_at: new Date().toISOString(),
    scope: "Local Docker, shared broker/MinIO/Mongo; isolated synthetic topic/database/prefix. One burst; not a sustained-load or Kubernetes benchmark.",
    percentile_method: "nearest rank, ceil(q*n)", event_count: count,
    isolation: { topic, database, object_store: base }, errors: [] };
  const created = [];
  const client = new MongoClient("mongodb://127.0.0.1:27027", { serverSelectionTimeoutMS: 5000 });
  const common = ["--network", network, "--mount", `type=bind,source=${root},target=/workspace,readonly`, "-w", "/workspace", "-e", "PYTHONPATH=/workspace"];
  const storageEnv = ["-e", "MINIO_ENDPOINT=http://minio:9000", "-e", "MINIO_ACCESS_KEY=finsight-local",
    "-e", "MINIO_SECRET_KEY=finsight-local-secret", "-e", "KAFKA_BOOTSTRAP_SERVERS=kafka:9092"];
  const probe = async (mode, extra = [], env = []) => {
    const result = await docker(["run", "--rm", ...common, ...storageEnv, ...env,
      "finsight-ingestion:dev", "python", "tests/performance/pipeline_probe.py", mode, ...extra]);
    return JSON.parse(result.split("\n").at(-1));
  };
  const save = async () => { await mkdir(dirname(output), { recursive: true }); await writeFile(output, JSON.stringify(report, null, 2) + "\n"); };
  try {
    await client.connect();
    report.commit = (await execute("git", ["rev-parse", "HEAD"], { cwd: root })).stdout.trim();
    console.log("Measuring existing Kafka, Parquet, MongoDB and frontend...");
    report.existing_kafka = await probe("kafka", ["--topic", "market-quotes,trades,user-actions,portfolio-snapshots"]);
    console.log("Kafka offsets captured; counting Bronze and latest completed Silver/Gold...");
    report.existing_storage = await probe("storage");
    console.log("Storage captured; measuring MongoDB and frontend HTTP...");
    report.existing_mongodb = await mongoSnapshot(client.db("finsight"));
    report.existing_stream_lag = streamingLag(report.existing_mongodb.progress, report.existing_kafka.partitions);
    for (const path of ["/api/health", "/analytics", "/api/analytics/market/latest", "/api/metrics"]) {
      console.log(`Measuring ${path}...`);
      try { (report.frontend ??= []).push(await httpSamples(`http://127.0.0.1:5173${path}`, 20)); }
      catch (error) { report.errors.push({ stage: path, message: error.message }); }
    }
    await save();
    console.log("Starting isolated Gateway -> Kafka -> Spark -> MongoDB probe...");
    await docker(["exec", "finsight-data-integration-kafka-1", "/opt/kafka/bin/kafka-topics.sh",
      "--bootstrap-server", "localhost:9092", "--create", "--topic", topic, "--partitions", "3", "--replication-factor", "1"]);
    await docker(["run", "-d", "--name", gatewayName, ...common, ...storageEnv,
      "-p", "127.0.0.1:18081:8080", "-e", "INGESTION_GATEWAY_TOKEN=benchmark-local-only",
      "finsight-ingestion:dev", "python", "tests/performance/pipeline_probe.py", "gateway", "--topic", topic]);
    created.push(gatewayName);
    const startup = performance.now();
    await docker(["run", "-d", "--name", streamName, ...common,
      "-e", "MARKET_TOPIC=" + topic, "-e", "KAFKA_BOOTSTRAP_SERVERS=kafka:9092", "-e", "STARTING_OFFSETS=earliest",
      "-e", "MONGO_URI=mongodb://mongodb:27017", "-e", "MONGO_DATABASE=" + database,
      "-e", "RUN_ID=" + runId, "-e", "CHECKPOINT_ROOT=/tmp/benchmark-checkpoints",
      "-e", "CURATED_ROOT=/tmp/benchmark-curated", "-e", "DIAGNOSTICS_ROOT=/tmp/benchmark-diagnostics",
      "-e", "SPARK_SHUFFLE_PARTITIONS=4", "-e", "PYSPARK_SUBMIT_ARGS=--driver-memory 1g pyspark-shell",
      "finsight-streaming:dev", "python", "tests/performance/pipeline_probe.py", "stream"]);
    created.push(streamName);
    let ready = false;
    while (performance.now() - startup < 180000) {
      if ((await docker(["logs", streamName])).includes("BENCHMARK_QUERY_READY")) { ready = true; break; }
      await pause(1000);
    }
    if (!ready) throw new Error("Spark query did not start within 180 seconds");
    report.spark_startup_ms = performance.now() - startup;
    const db = client.db(database), pending = new Map(), samples = [], gatewayMs = [], observationMs = [];
    let producing = true;
    const observer = (async () => {
      const deadline = performance.now() + 180000;
      while ((producing || pending.size) && performance.now() < deadline) {
        const docs = await db.collection("latest_market_metrics").find({}).toArray();
        const observed = Date.now();
        for (const doc of docs) {
          const event = pending.get(doc.asset_symbol);
          if (!event || doc.source !== "benchmark" || +doc.last_event_time !== event.sent_at_ms || doc.last_price !== event.price) continue;
          const elapsed = observed - event.sent_at_ms;
          observationMs.push(elapsed);
          samples.push({ ...event, observed_at_ms: observed, latency_ms: elapsed });
          pending.delete(doc.asset_symbol);
        }
        await pause(100);
      }
    })();
    const burstStart = performance.now();
    try {
      for (let i = 0; i < count; i++) {
        const sent = Date.now(), symbol = `PERF${String(i).padStart(4, "0")}`, eventId = crypto.randomUUID();
        const time = new Date(sent).toISOString(), price = 100000 + i;
        pending.set(symbol, { event_id: eventId, asset_symbol: symbol, sent_at_ms: sent, price });
        const start = performance.now();
        const response = await fetch("http://127.0.0.1:18081/v1/events", {
          method: "POST", headers: { "content-type": "application/json", "x-ingestion-token": "benchmark-local-only" },
          body: JSON.stringify({ event_id: eventId, event_type: "market_quote", schema_version: "1.0.0", source: "benchmark",
            event_time: time, ingestion_time: time, asset_symbol: symbol, payload: { close_price: price, currency: "VND" } }),
          signal: AbortSignal.timeout(20000),
        });
        const body = await response.json();
        if (response.status !== 202 || body.event_id !== eventId) throw new Error(`Gateway rejected event ${i}: ${response.status}`);
        gatewayMs.push(performance.now() - start);
      }
    } finally { producing = false; }
    report.gateway = { ...distribution(gatewayMs), accepted: gatewayMs.length,
      burst_duration_ms: performance.now() - burstStart };
    await observer;
    report.end_to_end = { boundary: "HTTP send on host -> first successful MongoDB read of the matching symbol/source/time/price; includes 100ms polling and reads. Excludes frontend rendering. One event per symbol.",
      ...distribution(observationMs), sample_count: observationMs.length, missing: [...pending.values()], samples };
    if (pending.size) report.errors.push({ stage: "end_to_end", message: `${pending.size} events not observed within timeout` });
    report.benchmark_kafka_before_bronze = await probe("kafka", ["--topic", topic, "--group", group]);
    console.log(`Observed ${samples.length}/${count}; running Kafka -> Bronze -> Silver/Gold batch...`);
    report.bronze = await probe("bronze", ["--base", base, "--run-id", runId, "--events", String(count)],
      ["-e", "BRONZE_TOPICS=" + topic, "-e", "BRONZE_CONSUMER_GROUP=" + group]);
    if (report.bronze.counters.accepted !== count) throw new Error("Bronze accepted count does not match published events");
    report.benchmark_kafka_after_bronze = await probe("kafka", ["--topic", topic, "--group", group]);
    await save();
    // Benchmark run is kept for audit. No global Lambda cutoff is published.
    const batchStarted = performance.now();
    const batchOutput = await docker(["run", "--rm", ...common,
      "-e", "AWS_ACCESS_KEY_ID=finsight-local", "-e", "AWS_SECRET_ACCESS_KEY=finsight-local-secret", "-e", "AWS_REGION=us-east-1",
      "-e", "PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 1g --conf spark.sql.shuffle.partitions=4 pyspark-shell",
      "finsight-streaming:dev", "python", "-m", "spark.jobs.batch.market_batch", "--input", `${base.replace("s3:", "s3a:")}/bronze`,
      "--output", base.replace("s3:", "s3a:"), "--run-id", runId], 600000);
    report.batch = { wall_duration_ms: performance.now() - batchStarted, metadata: JSON.parse(batchOutput.split("\n").at(-1)) };
    report.benchmark_storage = await probe("storage", ["--base", base]);
    if (report.batch.metadata.silver_rows !== count || report.batch.metadata.rejected_rows !== 0)
      throw new Error("Silver reconciliation failed");
    if (!(report.benchmark_storage.stages.gold.physical_rows > 0)) throw new Error("Gold has no rows");
    report.benchmark_mongodb = await mongoSnapshot(db);
  } catch (error) {
    report.errors.push({ stage: "benchmark", message: error.message.slice(0, 3000) });
    process.exitCode = 1;
  } finally {
    for (const name of created.reverse()) {
      await writeFile(resolve(dirname(output), `${name}.log`), await docker(["logs", name]).catch(() => ""));
      await docker(["rm", "-f", name]).catch(() => {});
    }
    await client.close();
    report.completed_at = new Date().toISOString();
    if (report.errors.length) process.exitCode = 1;
    await save();
    console.log(JSON.stringify({ output, gateway: report.gateway, end_to_end: report.end_to_end &&
      { ...distribution(report.end_to_end.samples.map((s) => s.latency_ms)), missing: report.end_to_end.missing.length }, errors: report.errors }, null, 2));
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) await main();
