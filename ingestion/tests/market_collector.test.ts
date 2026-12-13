import assert from "node:assert/strict";
import test from "node:test";
import { mkdir, mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { join, resolve, sep } from "node:path";
import { CollectionError, deliverMarketCycle, prepareMarketCycle, type MarketAsset, type CollectionOptions } from "../collectors/market_collection.ts";
import { MarketWorkerState, runMarketWorkerTick } from "../collectors/market_worker_state.ts";
import { collectionInterval } from "../collectors/market_worker.ts";
import { supabaseMarketStore } from "../collectors/supabase_market_store.ts";

const assets: MarketAsset[] = [
  { asset_id: "btc", symbol: "BTC", asset_type: "crypto", currency: "VND", provider_symbol: "bitcoin", data_source: "coingecko" },
  { asset_id: "eth", symbol: "ETH", asset_type: "crypto", currency: "VND", provider_symbol: "ethereum", data_source: "coingecko" },
  { asset_id: "vnre", symbol: "VNRE", asset_type: "index", currency: "VND", provider_symbol: "VNRE", data_source: "simulated_index" },
];
const at = "2026-11-25T00:00:00.000Z";
const prices = { bitcoin: { usd: 60_000, usd_24h_vol: 100, last_updated_at: Date.parse(at) / 1000 }, ethereum: { usd: 2000, usd_24h_vol: 50, last_updated_at: Date.parse(at) / 1000 } };
const options: CollectionOptions = {
  usdVndRate: 25_000, gatewayUrl: "http://gateway.test", gatewayToken: "never-persist-this-token",
  sleep: async () => {}, fetcher: async () => Response.json(prices),
};

test("headless source adapters preserve raw USD and save VND app rows", async () => {
  const cycle = await prepareMarketCycle(assets, options, at);
  assert.equal(cycle.prices.length, 2);
  assert.equal(cycle.events[0].payload.close_price, 60_000);
  assert.equal(cycle.events[0].payload.currency, "USD");
  assert.equal(cycle.prices[0].close_price, 1_500_000_000);
  assert.equal(cycle.prices[0].volume, 2_500_000);
  assert.equal(cycle.events.some((event) => event.asset_symbol === "VNRE"), false);
  assert.equal(cycle.sources.simulated_index, undefined);
  assert.deepEqual(cycle.sources.coingecko, { quotes: 2 });
});

test("repeated polls of the same provider timestamp preserve event and SQL identity", async () => {
  const first = await prepareMarketCycle(assets, options, at);
  const next = await prepareMarketCycle(assets, options, "2026-11-25T00:05:00.000Z");
  assert.deepEqual(first.prices, next.prices);
  assert.deepEqual(first.events.map(e => e.event_id), next.events.map(e => e.event_id));
  assert.equal(first.events[0].event_time, at);
  assert.notEqual(first.events[0].ingestion_time, next.events[0].ingestion_time);
});
test("crypto observations without a provider timestamp are not invented", async () => {
  const cycle = await prepareMarketCycle(assets, { ...options, fetcher: async () => Response.json({ bitcoin: { usd: 60000 } }) }, at);
  assert.equal(cycle.events.length, 0);
  assert.equal(cycle.sources.coingecko.error, "MISSING_QUOTES");
});

test("source retries recover transient failures with bounded attempts", async () => {
  let calls = 0;
  const cycle = await prepareMarketCycle(assets, { ...options, fetcher: async () => {
    calls++; return calls < 3 ? new Response(null, { status: 503 }) : Response.json(prices);
  } }, at);
  assert.equal(calls, 3);
  assert.equal(cycle.sources.coingecko.quotes, 2);
});

test("provider failures stay visible rather than passing simulated quotes as real data", async () => {
  const cycle = await prepareMarketCycle(assets, { ...options, fetcher: async () => new Response(null, { status: 429 }) }, at);
  assert.deepEqual(cycle.sources.coingecko, { quotes: 0, error: "HTTP_429" });
  assert.equal(cycle.events.length, 0);
});

test("Alpha Vantage quota and unsupported adapters are reported without leaking keys", async () => {
  const alpha = { ...assets[0], symbol: "AAPL", provider_symbol: "AAPL", data_source: "alpha_vantage" };
  const unsupported = { ...alpha, data_source: "unknown_provider" };
  const cycle = await prepareMarketCycle([alpha, unsupported], { ...options, alphaVantageKey: "provider-secret", fetcher: async () => Response.json({ Note: "quota provider-secret" }) }, at);
  assert.equal(cycle.sources.alpha_vantage.error, "PROVIDER_QUOTA");
  assert.equal(cycle.sources.unknown_provider.error, "ADAPTER_NOT_CONFIGURED");
  assert.equal(JSON.stringify(cycle).includes("provider-secret"), false);
});

const yahooAsset = (symbol: string, provider = `${symbol}.VN`): MarketAsset => ({
  asset_id: symbol.toLowerCase(), symbol, asset_type: "equity", currency: "VND", provider_symbol: provider, data_source: "yahoo",
});
const yahooQuote = (symbol: string, overrides: Record<string, unknown> = {}) => ({ chart: { error: null, result: [{ meta: {
  symbol, regularMarketPrice: 50_500, regularMarketVolume: 1234, currency: "VND", instrumentType: "EQUITY",
  regularMarketTime: Date.parse("2026-11-24T07:45:00Z") / 1000, ...overrides,
} }] } });

test("Yahoo collects banks and Vingroup in VND, gold in USD, preserving provider time and volume units", async () => {
  const catalog = [yahooAsset("GOLD", "GC=F"), ...["VIC", "VHM", "VCB", "BID", "CTG", "ACB"].map((symbol) => yahooAsset(symbol))];
  const yahooOptions = { ...options, fetcher: async (url: Parameters<typeof fetch>[0]) => {
    const symbol = decodeURIComponent(new URL(String(url)).pathname.split("/").at(-1)!);
    return Response.json(yahooQuote(symbol, symbol === "GC=F" ? { regularMarketPrice: 3500, currency: "USD", instrumentType: "FUTURE" } : {}));
  } };
  const cycle = await prepareMarketCycle(catalog, yahooOptions, at);
  assert.equal(cycle.sources.yahoo.quotes, 7);
  assert.equal(cycle.sources.yahoo.error, undefined);
  assert.equal(cycle.prices[0].close_price, 87_500_000);
  assert.equal(cycle.events[0].payload.close_price, 3500);
  assert.equal(cycle.events[0].payload.currency, "USD");
  for (const row of cycle.prices.slice(1)) assert.equal(row.close_price, 50_500);
  for (const row of cycle.prices) { assert.equal(row.volume, 1234); assert.equal(row.timestamp, "2026-11-24T07:45:00.000Z"); }
  assert.equal(cycle.sources.yahoo.symbols!.VCB.currency, "VND");
  const repeated = await prepareMarketCycle(catalog, yahooOptions, "2026-11-25T00:05:00Z");
  assert.deepEqual(repeated.events.map((event) => event.event_id), cycle.events.map((event) => event.event_id));
});

test("Yahoo failures are isolated per symbol and 404s are not retried", async () => {
  let calls = 0;
  const cycle = await prepareMarketCycle([yahooAsset("VCB"), yahooAsset("VN30", "^VN30"), ...assets], {
    ...options, fetcher: async (url) => {
      if (String(url).includes("coingecko")) return Response.json(prices);
      calls++;
      return String(url).includes("VCB.VN") ? Response.json(yahooQuote("VCB.VN")) : new Response(null, { status: 404 });
    },
  }, at);
  assert.equal(calls, 2);
  assert.equal(cycle.sources.yahoo.quotes, 1);
  assert.equal(cycle.sources.yahoo.error, "MISSING_QUOTES");
  assert.equal(cycle.sources.yahoo.symbols!.VN30.error, "HTTP_404");
  assert.equal(cycle.sources.coingecko.quotes, 2);
  assert.equal(cycle.events.length, 3);
});

test("Yahoo rejects mismatched symbols, currencies, invalid prices/times and index point levels", async () => {
  const cases: [Record<string, unknown>, string][] = [
    [{ symbol: "VHM.VN" }, "SYMBOL_MISMATCH"], [{ currency: "EUR" }, "CURRENCY_UNSUPPORTED"],
    [{ currency: "USD" }, "CURRENCY_MISMATCH"], [{ regularMarketPrice: 0 }, "INVALID_PRICE"],
    [{ regularMarketTime: null }, "QUOTE_TIME_INVALID"],
    [{ regularMarketTime: Date.parse("2026-11-25T01:00:00Z") / 1000 }, "QUOTE_TIME_INVALID"],
    [{ instrumentType: "INDEX" }, "INDEX_METADATA_MISMATCH"],
  ];
  for (const [overrides, code] of cases) {
    const cycle = await prepareMarketCycle([yahooAsset("VCB")], { ...options,
      fetcher: async () => Response.json(yahooQuote("VCB.VN", overrides)),
    }, at);
    assert.equal(cycle.events.length, 0, code);
    assert.equal(cycle.sources.yahoo.symbols!.VCB.error, code);
  }
});

test("Yahoo bounds concurrent provider calls and keeps catalog ordering", async () => {
  let active = 0;
  let maximum = 0;
  const catalog = Array.from({ length: 11 }, (_, index) => yahooAsset(`TEST${index}`));
  const cycle = await prepareMarketCycle(catalog, { ...options, fetcher: async (url) => {
    active++; maximum = Math.max(active, maximum);
    await new Promise((resolve) => setTimeout(resolve, 2));
    active--;
    return Response.json(yahooQuote(decodeURIComponent(new URL(String(url)).pathname.split("/").at(-1)!)));
  } }, at);
  assert.equal(maximum, 4);
  assert.deepEqual(cycle.events.map((event) => event.asset_symbol), catalog.map((asset) => asset.symbol));
});

test("NASDAQ keeps point values although Yahoo metadata reports USD", async () => {
  const asset = { ...yahooAsset("NASDAQ", "^IXIC"), currency: "PTS" };
  const cycle = await prepareMarketCycle([asset], { ...options, fetcher: async () => Response.json(
    yahooQuote("^IXIC", { instrumentType: "INDEX", currency: "USD", regularMarketPrice: 23733.535 }),
  ) }, at);
  assert.equal(cycle.prices[0].close_price, 23733.535);
  assert.equal(cycle.events[0].payload.currency, "PTS");
  assert.equal(cycle.events[0].payload.close_price, 23733.535);
});

test("KBS indices use actual traded bars in Vietnam time, excluding padding and future bars", async () => {
  const catalog = ["VN30", "VNINDEX"].map((symbol) => ({ ...yahooAsset(symbol, symbol), currency: "PTS", data_source: "kbs" }));
  const cycle = await prepareMarketCycle(catalog, { ...options, fetcher: async (url) => {
    const symbol = new URL(String(url)).pathname.split("/").at(-2);
    return Response.json({ symbol, data_1P: [
      { t: "2026-11-25 14:00", c: 9999, v: 1 },
      { t: "2026-11-24 16:00", c: 1900, v: 0 },
      { t: "2026-11-24 14:45", c: symbol === "VN30" ? 1793.14 : 1699.38, v: 2600 },
    ] });
  } }, at);
  assert.equal(cycle.sources.kbs.quotes, 2);
  assert.deepEqual(cycle.prices.map((row) => row.close_price), [1793.14, 1699.38]);
  assert.equal(cycle.events[0].payload.currency, "PTS");
  assert.equal(cycle.events[0].event_time, "2026-11-24T07:45:00.000Z");
});

test("gateway recovery retries stable event IDs and does not save app prices twice", async () => {
  const cycle = await prepareMarketCycle(assets, options, at);
  const originalIds = cycle.events.map((event) => event.event_id);
  let saved = 0;
  const store = { loadAssets: async () => assets, savePrices: async () => { saved++; } };
  const failed = await deliverMarketCycle(cycle, store, { ...options, fetcher: async () => new Response(null, { status: 503 }) });
  assert.equal(failed.complete, false);
  assert.deepEqual(cycle.events.map((event) => event.event_id), originalIds);
  const received: string[] = [];
  const recovered = await deliverMarketCycle(cycle, store, { ...options, fetcher: async (_url, init) => {
    received.push(JSON.parse(String(init?.body)).event_id); return new Response(null, { status: 202 });
  } });
  assert.equal(recovered.complete, true);
  assert.deepEqual(received, originalIds);
  assert.equal(saved, 1);
});

test("a price-store outage retains its work while Kafka delivery continues", async () => {
  const cycle = await prepareMarketCycle(assets, options, at);
  let storeDown = true;
  let published = 0;
  const store = { loadAssets: async () => assets, savePrices: async () => { if (storeDown) throw new CollectionError("PRICE_STORE_WRITE_FAILED"); } };
  const delivery = { ...options, fetcher: async () => { published++; return new Response(null, { status: 202 }); } };
  assert.equal((await deliverMarketCycle(cycle, store, delivery)).complete, false);
  assert.equal(cycle.events.length, 0);
  storeDown = false;
  assert.equal((await deliverMarketCycle(cycle, store, delivery)).complete, true);
  assert.equal(published, 2);
});

test("disk outbox survives a worker restart and drains even during a source outage", async (context) => {
  const base = resolve(".tmp");
  await mkdir(base, { recursive: true });
  const directory = await mkdtemp(join(base, "market-collector-test-"));
  context.after(async () => {
    if (!resolve(directory).startsWith(base + sep) || !directory.includes("market-collector-test-")) throw new Error("Unsafe test cleanup path");
    await rm(directory, { recursive: true, force: true });
  });
  const store = { loadAssets: async () => assets, savePrices: async () => {} };
  const first = await runMarketWorkerTick(store, new MarketWorkerState(directory), { ...options, fetcher: async (url) => {
    return String(url).includes("coingecko") ? Response.json(prices) : new Response(null, { status: 503 });
  } }, 300, at);
  assert.equal(first.pending_cycles, 1);
  const files = await readdir(join(directory, "outbox"));
  const raw = await readFile(join(directory, "outbox", files[0]), "utf8");
  assert.equal(raw.includes(options.gatewayToken!), false);
  const originalIds = JSON.parse(raw).events.map((event: { event_id: string }) => event.event_id);
  const delivered: string[] = [];
  const second = await runMarketWorkerTick(store, new MarketWorkerState(directory), { ...options, fetcher: async (url, init) => {
    if (String(url).includes("coingecko")) return new Response(null, { status: 429 });
    delivered.push(JSON.parse(String(init?.body)).event_id);
    return new Response(null, { status: 202 });
  } }, 300, "2026-11-25T00:05:00.000Z");
  assert.equal(second.pending_cycles, 0);
  assert.equal(second.real_collection_cycles, 1);
  assert.equal(second.last_real_quotes, 0);
  assert.equal(second.error, "coingecko:HTTP_429");
  assert.ok(originalIds.every((id: string) => delivered.includes(id)));
  assert.equal((await readdir(join(directory, "outbox"))).length, 0);
});

test("collector interval defaults to five minutes and rejects invalid cadence", () => {
  assert.equal(collectionInterval("300"), 300);
  for (const value of ["0", "29", "NaN", "12.5", "86401"]) assert.throws(() => collectionInterval(value), /INTERVAL_INVALID/);
});

test("Supabase adapter keeps the idempotent price upsert key", async () => {
  let conflict = "";
  let ignoreDuplicates = false;
  const client = { from: (table: string) => table === "market_assets"
    ? { select: () => ({ eq: async () => ({ data: assets, error: null }) }) }
    : { upsert: async (_rows: unknown, settings: { onConflict: string; ignoreDuplicates?: boolean }) => { conflict = settings.onConflict; ignoreDuplicates = settings.ignoreDuplicates === true; return { error: null }; } } };
  const store = supabaseMarketStore(client as never);
  assert.deepEqual(await store.loadAssets(), assets);
  await store.savePrices((await prepareMarketCycle(assets, options, at)).prices);
  assert.equal(conflict, "asset_id,timestamp,source");
  assert.equal(ignoreDuplicates, true);
});
