/** Finish and verify a prepared, acknowledged full replay; all data services are real. */
import { spawn } from "node:child_process";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createWriteStream } from "node:fs";
import { resolve } from "node:path";

const root = resolve(import.meta.dirname, "../..");
const runId = process.argv[2] ?? "full-20261213T112202Z";
if (!/^full-[A-Za-z0-9_-]+$/.test(runId)) throw new Error("Invalid audit run ID");
const folder = resolve(root, ".tmp/full-replay", runId);
const database = runId.replaceAll("-", "_");
const base = `s3a://fin-sight/audits/${runId}`;
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const load = async (name) => JSON.parse(await readFile(resolve(folder, name), "utf8"));
const exists = async (name) => { try { await readFile(resolve(folder, name)); return true; } catch { return false; } };
const save = async (name, value) => writeFile(resolve(folder, name), JSON.stringify(value, null, 2) + "\n");
await mkdir(folder, { recursive: true });

async function docker(args, label) {
  const log = createWriteStream(resolve(folder, `${label}.log`), { flags: "a" });
  let stdout = "", stderrTail = "";
  const code = await new Promise((resolve, reject) => {
    const child = spawn("docker", args, { cwd: root, windowsHide: true });
    child.stdout.on("data", (data) => { log.write(data); stdout += data; });
    child.stderr.on("data", (data) => { log.write(data); stderrTail = (stderrTail + data).slice(-6000); });
    child.on("error", reject);
    child.on("close", resolve);
  });
  log.end();
  if (code !== 0) throw new Error(`${label} failed (${code}): ${stderrTail}`);
  return stdout.trim();
}

async function stage(name, operation) {
  console.log(JSON.stringify({ stage: name, state: "started", at: new Date().toISOString() }));
  await save("phase.json", { stage: name, state: "started", at: new Date().toISOString() });
  const result = await operation();
  await save("phase.json", { stage: name, state: "completed", at: new Date().toISOString() });
  console.log(JSON.stringify({ stage: name, state: "completed", at: new Date().toISOString() }));
  return result;
}

const mount = ["--network", "finsight-data-integration_default",
  "--mount", `type=bind,source=${root},target=/workspace,readonly`,
  "--mount", `type=bind,source=${folder},target=/audit`, "-w", "/workspace"];
const mongoEnv = ["-e", "MONGO_URI=mongodb://mongodb:27017", "-e", `MONGO_DATABASE=${database}`];
const sparkEnv = ["-e", "PYTHONPATH=/workspace/tests/performance/mongo_ack_hook:/workspace",
  "-e", "FINSIGHT_ACK_DIR=/audit/mongo-acks", ...mongoEnv,
  "-e", "AWS_ACCESS_KEY_ID=finsight-local", "-e", "AWS_SECRET_ACCESS_KEY=finsight-local-secret", "-e", "AWS_REGION=us-east-1",
  "-e", "PYSPARK_SUBMIT_ARGS=--master local[4] --driver-memory 4g --conf spark.sql.shuffle.partitions=8 pyspark-shell"];

try {
  if (!(await load("source-verification.json")).passed) throw new Error("Source IDs have not been verified");
  await stage("wait_full_gateway_and_bronze", async () => {
    while (!(await exists("publisher.done"))) await pause(5000);
    const publication = await load("publish.json");
    const snapshot = await load("snapshot.json");
    if (publication.acknowledged !== snapshot.rows) throw new Error("Full acknowledgment count mismatch");
    for (;;) {
      const state = JSON.parse(await docker(["inspect", "--format", "{{json .State}}", "finsight-full-bronze"], "bronze-state"));
      if (!state.Running) {
        if (state.ExitCode !== 0) throw new Error(`Bronze worker failed with ${state.ExitCode}`);
        break;
      }
      await pause(5000);
    }
    const offsets = await docker(["run", "--rm", ...mount, "-e", "PYTHONPATH=/workspace",
      "-e", "KAFKA_BOOTSTRAP_SERVERS=kafka:9092", "finsight-ingestion:dev", "python", "tests/performance/pipeline_probe.py",
      "kafka", "--topic", runId, "--group", `${runId}-bronze`], "kafka-final");
    const kafka = JSON.parse(offsets.split("\n").at(-1));
    await save("kafka.json", kafka);
    if (kafka.known_lag_total !== 0 || kafka.uncommitted_partitions !== 0) throw new Error("Bronze Kafka lag is not zero");
  });
  if (!(await exists("stream.json"))) {
    await stage("mongo_schema", () => docker(["run", "--rm", ...mount, "-e", "PYTHONPATH=/workspace", ...mongoEnv,
      "finsight-streaming:dev", "python", "-m", "serving.mongo_setup"], "mongo-schema"));
    await stage("full_kafka_stream_to_mongodb", () => docker(["run", "--rm", "--name", "finsight-full-stream", "--memory", "7g",
      ...mount, ...sparkEnv, "-e", "KAFKA_BOOTSTRAP_SERVERS=kafka:9092", "-e", `MARKET_TOPIC=${runId}`,
      "-e", "STARTING_OFFSETS=earliest", "-e", `RUN_ID=${runId}`, "-e", "SPARK_SHUFFLE_PARTITIONS=8",
      "-e", "CHECKPOINT_ROOT=/audit/checkpoints", "-e", "CURATED_ROOT=/audit/curated", "-e", "DIAGNOSTICS_ROOT=/audit/diagnostics",
      "finsight-streaming:dev", "python", "tests/performance/full_replay_audit.py", "stream"], "stream"));
  }
  if (!(await exists("batch.json"))) {
    await stage("full_bronze_silver_gold_mongodb", async () => {
      const output = await docker(["run", "--rm", "--name", "finsight-full-batch", "--memory", "7g", ...mount, ...sparkEnv,
        "finsight-streaming:dev", "python", "-m", "spark.jobs.batch.market_batch", "--input", `${base}/bronze`,
        "--output", base, "--run-id", runId, "--publish-mongo"], "batch");
      const metadata = output.split("\n").filter((line) => line.startsWith("{")).map((line) => JSON.parse(line))
        .find((value) => value.run_id === runId && value.output_paths);
      if (!metadata) throw new Error("No completed batch metadata was returned");
      await save("batch.json", metadata);
    });
  }
  await stage("full_id_payload_gold_and_mongodb_reconciliation", () => docker(["run", "--rm", "--name", "finsight-full-verification",
    "--memory", "7g", ...mount, ...sparkEnv, "finsight-streaming:dev", "python", "tests/performance/full_replay_audit.py",
    "verify", "--base", base, "--run-id", runId], "verification"));
  const report = { run_id: runId, database, object_store: base, source_audit: await load("source-audit.json"),
    source_snapshot: await load("snapshot.json"), source_id_verification: await load("source-verification.json"),
    gateway: await load("publish.json"), kafka: await load("kafka.json"), bronze: await load("bronze.json"),
    batch: await load("batch.json"), verification: await load("verification.json"),
    dashboard: { status: "pending authenticated API and browser verification" } };
  const destination = resolve(root, "docs/evidence/full-replay-audit-2026-12-13.json");
  await writeFile(destination, JSON.stringify(report, null, 2) + "\n");
  console.log(JSON.stringify({ stage: "backend_audit_complete", report: destination, passed: report.verification.passed }));
} catch (error) {
  await save("phase.json", { state: "failed", message: error.message, at: new Date().toISOString() });
  console.error(error.message);
  process.exitCode = 1;
}
