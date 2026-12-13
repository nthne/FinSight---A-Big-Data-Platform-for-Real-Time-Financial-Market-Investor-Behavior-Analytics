import { resolve } from "node:path";
import { requireMatchingFxReference } from "../../supabase/functions/market-refresh/market-policy.ts";
import { pathToFileURL } from "node:url";
import { createClient } from "@supabase/supabase-js";
import type { Database } from "../../src/integrations/supabase/types.ts";
import { CollectionError, errorCode, sleep, type CollectionOptions } from "./market_collection.ts";
import { supabaseMarketStore } from "./supabase_market_store.ts";
import { MarketWorkerState, runMarketWorkerTick } from "./market_worker_state.ts";

export function collectionInterval(value = process.env.MARKET_COLLECTION_INTERVAL_SECONDS ?? "300") {
  const seconds = Number(value);
  if (!Number.isInteger(seconds) || seconds < 30 || seconds > 86400) throw new CollectionError("INTERVAL_INVALID");
  return seconds;
}

export async function main() {
  const interval = collectionInterval();
  const url = process.env.SUPABASE_URL;
  const key = process.env.SUPABASE_SECRET_KEY || process.env.SUPABASE_SERVICE_ROLE_KEY;
  const gatewayUrl = process.env.INGESTION_GATEWAY_URL;
  const gatewayToken = process.env.INGESTION_GATEWAY_TOKEN;
  const rate = Number(process.env.USD_VND_RATE);
  if (!url || !key) throw new CollectionError("SUPABASE_CONFIG_MISSING");
  if (!gatewayUrl || !gatewayToken) throw new CollectionError("GATEWAY_CONFIG_MISSING");
  if (!Number.isFinite(rate) || rate <= 0 || !process.env.USD_VND_RATE_DATE || !process.env.USD_VND_RATE_SOURCE) {
    throw new CollectionError("FX_REFERENCE_MISSING");
  }
  try {
    requireMatchingFxReference(rate, process.env.USD_VND_RATE_DATE, process.env.USD_VND_RATE_SOURCE);
  } catch {
    throw new CollectionError("FX_REFERENCE_MISMATCH");
  }
  const stop = new AbortController();
  for (const signal of ["SIGINT", "SIGTERM"] as const) process.once(signal, () => stop.abort());
  const boundedFetch: typeof fetch = (input, init) => fetch(input, {
    ...init, signal: AbortSignal.any([stop.signal, AbortSignal.timeout(15_000), ...(init?.signal ? [init.signal] : [])]),
  });
  const client = createClient<Database>(url, key, {
    auth: { persistSession: false, autoRefreshToken: false },
    db: { retry: false },
    global: { fetch: boundedFetch },
  });
  const store = supabaseMarketStore(client);
  const state = new MarketWorkerState(resolve(process.env.MARKET_COLLECTOR_STATE_DIR ?? ".tmp/market-collector"));
  const once = process.argv.includes("--once");
  do {
    const started = Date.now();
    const options: CollectionOptions = {
      usdVndRate: rate, alphaVantageKey: process.env.ALPHA_VANTAGE_API_KEY,
      gatewayUrl, gatewayToken, fetcher: boundedFetch,
      signal: AbortSignal.any([stop.signal, AbortSignal.timeout(240_000)]),
    };
    try {
      const status = await runMarketWorkerTick(store, state, options, interval);
      console.log(JSON.stringify({ event: "market_collection", ...status }));
      if (once) { process.exitCode = status.last_real_quotes > 0 && status.pending_cycles === 0 ? 0 : 1; break; }
    } catch (error) {
      console.error(JSON.stringify({ event: "market_collection_error", timestamp: new Date().toISOString(), code: errorCode(error) }));
      if (once) { process.exitCode = 1; break; }
    }
    // The collector's timer is independent of the Bronze/Spark batch worker.
    // Await each cycle so an overrun cannot create overlapping source calls.
    const delay = Math.max(1000, interval * 1000 - (Date.now() - started));
    try { await sleep(delay, stop.signal); } catch { break; }
  } while (!stop.signal.aborted);
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().catch((error) => {
    console.error(JSON.stringify({ event: "collector_start_error", code: errorCode(error) }));
    process.exitCode = 1;
  });
}
