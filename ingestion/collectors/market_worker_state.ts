import { mkdir, readFile, readdir, rename, unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import {
  CollectionError, deliverMarketCycle, errorCode, prepareMarketCycle,
  type CollectionOptions, type MarketStore, type PendingCycle,
} from "./market_collection.ts";

export class MarketWorkerState {
  directory: string;
  constructor(directory: string) { this.directory = directory; }
  async initialize() { await mkdir(join(this.directory, "outbox"), { recursive: true }); }
  async atomicJson(path: string, value: unknown) {
    await writeFile(`${path}.tmp`, JSON.stringify(value, null, 2));
    await rename(`${path}.tmp`, path);
  }
  cyclePath(id: string) {
    if (!/^market-[0-9TZ]+$/.test(id)) throw new CollectionError("OUTBOX_ID_INVALID");
    return join(this.directory, "outbox", `${id}.json`);
  }
  async save(cycle: PendingCycle) { await this.atomicJson(this.cyclePath(cycle.cycle_id), cycle); }
  async remove(cycle: PendingCycle) { await unlink(this.cyclePath(cycle.cycle_id)); }
  async pending() {
    const files = (await readdir(join(this.directory, "outbox"))).filter((name) => name.endsWith(".json")).sort();
    const cycles: PendingCycle[] = [];
    for (const name of files.slice(0, 100)) {
      const cycle = JSON.parse(await readFile(join(this.directory, "outbox", name), "utf8")) as PendingCycle;
      if (cycle.version !== 1 || !Array.isArray(cycle.events) || !Array.isArray(cycle.prices)) throw new CollectionError("OUTBOX_INVALID");
      this.cyclePath(cycle.cycle_id);
      cycles.push(cycle);
    }
    return { cycles, count: files.length };
  }
  async status(): Promise<Record<string, any>> {
    try { return JSON.parse(await readFile(join(this.directory, "status.json"), "utf8")); }
    catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return {}; throw error; }
  }
  async writeStatus(status: Record<string, any>) { await this.atomicJson(join(this.directory, "status.json"), status); }
}

export async function runMarketWorkerTick(
  store: MarketStore, state: MarketWorkerState, options: CollectionOptions,
  intervalSeconds = 300, observedAt = new Date().toISOString(),
) {
  await state.initialize();
  const previous = await state.status();
  let cycle: PendingCycle | undefined;
  let collectionError: string | undefined;
  try {
    cycle = await prepareMarketCycle(await store.loadAssets(), options, observedAt);
    // Persist the raw events and app rows before either network write.
    await state.save(cycle);
  } catch (error) { collectionError = errorCode(error); }
  let delivered = 0;
  let deliveryError: string | undefined;
  // Old pending events are also retried when the source API itself is down.
  for (const pending of (await state.pending()).cycles) {
    if (options.signal?.aborted) break;
    const result = await deliverMarketCycle(pending, store, options, (updated) => state.save(updated));
    delivered += result.accepted;
    if (result.complete) await state.remove(pending);
    else deliveryError = result.store_error ?? "EVENTS_PENDING";
  }
  const pending = await state.pending();
  const realQuotes = Object.entries(cycle?.sources ?? {}).reduce(
    (total, [name, result]) => total + (name === "simulated_index" ? 0 : result.quotes), 0,
  );
  const quotes = cycle?.prices.length ?? 0;
  const providerErrors = Object.entries(cycle?.sources ?? {})
    .filter(([, source]) => source.error && source.error !== "ADAPTER_NOT_CONFIGURED")
    .map(([name, source]) => `${name}:${source.error}`);
  const status = {
    attempts: (previous.attempts ?? 0) + 1,
    collection_cycles: (previous.collection_cycles ?? 0) + (quotes > 0 ? 1 : 0),
    real_collection_cycles: (previous.real_collection_cycles ?? 0) + (realQuotes > 0 ? 1 : 0),
    quotes_collected: (previous.quotes_collected ?? 0) + quotes,
    real_quotes_collected: (previous.real_quotes_collected ?? 0) + realQuotes,
    last_real_collection_at: realQuotes ? observedAt : previous.last_real_collection_at ?? null,
    interval_seconds: intervalSeconds,
    last_started_at: observedAt,
    last_finished_at: new Date().toISOString(),
    last_cycle_id: cycle?.cycle_id ?? null,
    last_quotes: quotes,
    last_real_quotes: realQuotes,
    last_delivered: delivered,
    pending_cycles: pending.count,
    sources: cycle?.sources ?? {},
    error: collectionError ?? deliveryError ?? (providerErrors.length ? providerErrors.join(",") : null),
  };
  await state.writeStatus(status);
  return status;
}
