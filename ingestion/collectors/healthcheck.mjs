import { readFile } from "node:fs/promises";
import { join } from "node:path";

try {
  const directory = process.env.MARKET_COLLECTOR_STATE_DIR ?? "/app/state";
  const status = JSON.parse(await readFile(join(directory, "status.json"), "utf8"));
  const limit = (Number(status.interval_seconds ?? 300) * 2 + 60) * 1000;
  if (!status.last_real_collection_at || Date.now() - Date.parse(status.last_real_collection_at) > limit) process.exitCode = 1;
  if (Date.now() - Date.parse(status.last_finished_at) > limit) process.exitCode = 1;
  if (status.pending_cycles > 0) process.exitCode = 1;
} catch { process.exitCode = 1; }
