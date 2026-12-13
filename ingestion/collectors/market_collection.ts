import { quoteInAssetCurrency } from "../../src/lib/market-currency.ts";
import { coinGeckoObservationTime } from "../../supabase/functions/market-refresh/market-policy.ts";
import { buildMarketQuoteEvent, publishAppEvent, type FinSightEvent } from "../producers/app_event_producer.ts";

export type MarketAsset = {
  asset_id: string; symbol: string; asset_type: string; currency: string | null;
  provider_symbol: string | null; data_source: string | null;
};
export type MarketPriceRow = {
  asset_id: string; timestamp: string; close_price: number; volume: number | null; source: string;
};
export type MarketStore = {
  loadAssets(): Promise<MarketAsset[]>;
  savePrices(rows: MarketPriceRow[]): Promise<void>;
};
export type PendingCycle = {
  version: 1; cycle_id: string; collected_at: string;
  prices: MarketPriceRow[]; events: FinSightEvent[]; app_saved: boolean;
  sources: Record<string, { quotes: number; error?: string; symbols?: Record<string, {
    provider_symbol: string; timestamp?: string; currency?: string; error?: string;
  }> }>;
};
export type CollectionOptions = {
  usdVndRate: number; alphaVantageKey?: string; gatewayUrl?: string; gatewayToken?: string;
  fetcher?: typeof fetch; signal?: AbortSignal; sleep?: (milliseconds: number) => Promise<void>;
};

export class CollectionError extends Error {
  code: string;
  constructor(code: string) { super(code); this.code = code; }
}

// Provider URLs can contain API keys. Logs contain our error codes only.
export function errorCode(error: unknown): string {
  return error instanceof CollectionError ? error.code : "REQUEST_FAILED";
}

export function sleep(milliseconds: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(new CollectionError("STOPPED")); return; }
    const stop = () => { clearTimeout(timer); reject(new CollectionError("STOPPED")); };
    const timer = setTimeout(() => { signal?.removeEventListener("abort", stop); resolve(); }, milliseconds);
    signal?.addEventListener("abort", stop, { once: true });
  });
}

async function retry<T>(operation: () => Promise<T>, options: CollectionOptions): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    if (options.signal?.aborted) throw new CollectionError("STOPPED");
    try { return await operation(); }
    catch (error) {
      if (attempt >= 2 || options.signal?.aborted || (error instanceof CollectionError &&
        /^HTTP_(400|401|403|404|422)$/.test(error.code))) throw error;
      await (options.sleep ?? ((ms) => sleep(ms, options.signal)))(1000 * 2 ** attempt);
    }
  }
}

async function providerJson(url: string, options: CollectionOptions): Promise<any> {
  return retry(async () => {
    const timeout = AbortSignal.timeout(10_000);
    const response = await (options.fetcher ?? fetch)(url, {
      signal: options.signal ? AbortSignal.any([options.signal, timeout]) : timeout,
    });
    if (!response.ok) throw new CollectionError(`HTTP_${response.status}`);
    return response.json();
  }, options);
}

function validVolume(value: unknown): number | null {
  if (value == null) return null;
  const amount = Number(value);
  return Number.isFinite(amount) && amount >= 0 ? amount : null;
}

export async function prepareMarketCycle(
  assets: MarketAsset[], options: CollectionOptions, observedAt = new Date().toISOString(),
): Promise<PendingCycle> {
  // Real-only collection: never generate prices for synthetic catalog entries.
  assets = assets.filter((asset) => !["simulation", "simulated_index", "mock", "seed", "synthetic"].includes(asset.data_source ?? "") && asset.symbol !== "VNRE");
  type Quote = { asset: MarketAsset; close: number; volume: number | null; source: string; currency: string; timestamp: string };
  const quotes: Quote[] = [];
  const sources: PendingCycle["sources"] = {};
  const crypto = assets.filter((a) => a.data_source === "coingecko" && a.provider_symbol);
  if (crypto.length) {
    try {
      const ids = encodeURIComponent(crypto.map((a) => a.provider_symbol).join(","));
      const json = await providerJson(`https://api.coingecko.com/api/v3/simple/price?ids=${ids}&vs_currencies=usd&include_24hr_vol=true&include_last_updated_at=true`, options);
      for (const asset of crypto) {
        const item = json[asset.provider_symbol!];
        const close = Number(item?.usd);
        const timestamp = coinGeckoObservationTime(item?.last_updated_at);
        if (!Number.isFinite(close) || close <= 0 || !timestamp) continue;
        quotes.push({ asset, close, volume: validVolume(item.usd_24h_vol), source: "coingecko", currency: "USD", timestamp });
      }
      sources.coingecko = { quotes: quotes.filter((q) => q.source === "coingecko").length };
      if (sources.coingecko.quotes < crypto.length) sources.coingecko.error = "MISSING_QUOTES";
    } catch (error) { sources.coingecko = { quotes: 0, error: errorCode(error) }; }
  }
  const yahoo = assets.filter((a) => a.data_source === "yahoo" && a.provider_symbol);
  if (yahoo.length) {
    const status: PendingCycle["sources"][string] = { quotes: 0, symbols: {} };
    sources.yahoo = status;
    const results: (Quote | undefined)[] = new Array(yahoo.length);
    let cursor = 0;
    // Bounded concurrency keeps a large catalog within the worker's cycle budget.
    await Promise.all(Array.from({ length: Math.min(4, yahoo.length) }, async () => {
      while (cursor < yahoo.length && !options.signal?.aborted) {
        const index = cursor++;
        const asset = yahoo[index];
        const providerSymbol = asset.provider_symbol!;
        const detail: NonNullable<typeof status.symbols>[string] = { provider_symbol: providerSymbol };
        status.symbols![asset.symbol] = detail;
        try {
          const json = await providerJson(`https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(providerSymbol)}?range=5d&interval=1d`, options);
          const meta = json.chart?.result?.[0]?.meta;
          if (json.chart?.error || !meta) throw new CollectionError("MISSING_QUOTES");
          if (meta.symbol !== providerSymbol) throw new CollectionError("SYMBOL_MISMATCH");
          // PTS is an explicit non-monetary unit, not an ISO currency or FX input.
          const indexQuote = meta.instrumentType === "INDEX";
          if (indexQuote && asset.currency !== "PTS") throw new CollectionError("INDEX_METADATA_MISMATCH");
          const currency = indexQuote ? "PTS" : String(meta.currency ?? "").toUpperCase();
          if (!["USD", "VND", "PTS"].includes(currency)) throw new CollectionError("CURRENCY_UNSUPPORTED");
          if (providerSymbol.endsWith(".VN") && currency !== "VND") throw new CollectionError("CURRENCY_MISMATCH");
          const close = Number(meta.regularMarketPrice);
          if (!Number.isFinite(close) || close <= 0) throw new CollectionError("INVALID_PRICE");
          const milliseconds = Number(meta.regularMarketTime) * 1000;
          if (!Number.isFinite(milliseconds) || milliseconds <= 0 || milliseconds > Date.parse(observedAt) + 300_000) {
            throw new CollectionError("QUOTE_TIME_INVALID");
          }
          // Keep the actual last trade time when the exchange is closed/delayed.
          // Do not turn a repeated closing quote into a fresh five-minute tick.
          const timestamp = new Date(milliseconds).toISOString();
          results[index] = { asset, close, volume: validVolume(meta.regularMarketVolume), source: "yahoo", currency, timestamp };
          detail.timestamp = timestamp;
          detail.currency = currency;
          status.quotes++;
        } catch (error) { detail.error = errorCode(error); }
      }
    }));
    for (const asset of yahoo) {
      status.symbols![asset.symbol] ??= { provider_symbol: asset.provider_symbol!, error: "STOPPED" };
    }
    quotes.push(...results.filter((quote): quote is Quote => quote !== undefined));
    if (status.quotes < yahoo.length) status.error = "MISSING_QUOTES";
  }
  const kbs = assets.filter((asset) => asset.data_source === "kbs" && asset.provider_symbol);
  if (kbs.length) {
    const status: PendingCycle["sources"][string] = { quotes: 0, symbols: {} };
    sources.kbs = status;
    const formatDate = (milliseconds: number) => {
      const local = new Date(milliseconds + 7 * 3600_000).toISOString().slice(0, 10).split("-");
      return `${local[2]}-${local[1]}-${local[0]}`;
    };
    const now = Date.parse(observedAt);
    for (const asset of kbs) {
      const symbol = asset.provider_symbol!;
      const detail: NonNullable<typeof status.symbols>[string] = { provider_symbol: symbol };
      status.symbols![asset.symbol] = detail;
      try {
        if (!["VN30", "VNINDEX"].includes(symbol) || asset.currency !== "PTS") throw new CollectionError("INDEX_METADATA_MISMATCH");
        const dates = new URLSearchParams({ sdate: formatDate(now - 7 * 86400_000), edate: formatDate(now) });
        const json = await providerJson(`https://kbbuddywts.kbsec.com.vn/iis-server/investment/index/${symbol}/data_1P?${dates}`, options);
        if (json.symbol !== symbol) throw new CollectionError("SYMBOL_MISMATCH");
        // KBS pads lunch/closed periods with zero-volume bars. Use the last
        // actual traded minute and its +07:00 source time, never collection time.
        const bars = (Array.isArray(json.data_1P) ? json.data_1P : [])
          .filter((bar: any) => /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$/.test(bar.t ?? "") && Number(bar.v) > 0)
          .map((bar: any) => ({ close: Number(bar.c), volume: validVolume(bar.v), milliseconds: Date.parse(`${bar.t.replace(" ", "T")}:00+07:00`) }))
          .filter((bar: any) => Number.isFinite(bar.close) && bar.close > 0 && Number.isFinite(bar.milliseconds) && bar.milliseconds <= now)
          .sort((a: any, b: any) => b.milliseconds - a.milliseconds);
        if (!bars.length) throw new CollectionError("MISSING_QUOTES");
        const bar = bars[0];
        const timestamp = new Date(bar.milliseconds).toISOString();
        quotes.push({ asset, close: bar.close, volume: bar.volume, timestamp, currency: "PTS", source: "kbs" });
        detail.timestamp = timestamp; detail.currency = "PTS";
        status.quotes++;
      } catch (error) { detail.error = errorCode(error); }
    }
    if (status.quotes < kbs.length) status.error = "MISSING_QUOTES";
  }
  const equities = assets.filter((a) => a.data_source === "alpha_vantage" && a.provider_symbol);
  if (equities.length) {
    sources.alpha_vantage = { quotes: 0 };
    if (!options.alphaVantageKey) sources.alpha_vantage.error = "API_KEY_MISSING";
    else for (const [index, asset] of equities.entries()) {
      try {
        if (index) await (options.sleep ?? ((ms) => sleep(ms, options.signal)))(1250);
        const url = new URL("https://www.alphavantage.co/query");
        url.search = new URLSearchParams({ function: "GLOBAL_QUOTE", symbol: asset.provider_symbol!, apikey: options.alphaVantageKey }).toString();
        const json = await providerJson(url.toString(), options);
        const quote = json["Global Quote"];
        const close = Number(quote?.["05. price"]);
        if (!Number.isFinite(close) || close <= 0) throw new CollectionError(json.Note || json.Information ? "PROVIDER_QUOTA" : "MISSING_QUOTES");
        quotes.push({ asset, close, volume: validVolume(quote["06. volume"]), source: "alpha_vantage", currency: "USD",
          timestamp: quote["07. latest trading day"] ? new Date(`${quote["07. latest trading day"]}T20:00:00Z`).toISOString() : observedAt });
        sources.alpha_vantage.quotes++;
      } catch (error) { sources.alpha_vantage.error = errorCode(error); }
      if (options.signal?.aborted) break;
    }
  }
  for (const source of new Set(assets.map((a) => a.data_source).filter(Boolean))) {
    if (!sources[source!]) sources[source!] = { quotes: 0, error: "ADAPTER_NOT_CONFIGURED" };
  }
  const prices = quotes.map((quote) => {
    const converted = quoteInAssetCurrency(quote, quote.asset.currency, options.usdVndRate);
    return { asset_id: quote.asset.asset_id, timestamp: quote.timestamp, close_price: converted.close, volume: converted.volume, source: quote.source };
  });
  const events = quotes.map((quote) => buildMarketQuoteEvent({
    symbol: quote.asset.symbol, close: quote.close, source: quote.source, volume: quote.volume,
    currency: quote.currency, timestamp: quote.timestamp, providerSymbol: quote.asset.provider_symbol,
  }, observedAt));
  return { version: 1, cycle_id: `market-${observedAt.replace(/[^0-9TZ]/g, "")}`,
    collected_at: observedAt, prices, events, app_saved: prices.length === 0, sources };
}

/** Checkpoint after successful phases; retries keep the original event IDs. */
export async function deliverMarketCycle(
  cycle: PendingCycle, store: MarketStore, options: CollectionOptions,
  checkpoint: (cycle: PendingCycle) => Promise<void> = async () => {},
) {
  if (!options.gatewayUrl || !options.gatewayToken) throw new CollectionError("GATEWAY_CONFIG_MISSING");
  let accepted = 0;
  let storeError: string | undefined;
  if (!cycle.app_saved) {
    try {
      await retry(() => store.savePrices(cycle.prices), options);
      cycle.app_saved = true;
      await checkpoint(cycle);
    } catch (error) { storeError = errorCode(error); }
  }
  for (const event of [...cycle.events]) {
    try {
      await retry(() => publishAppEvent(event, { gatewayUrl: options.gatewayUrl, token: options.gatewayToken,
        fetcher: options.fetcher, timeoutMs: 10_000 }), options);
    } catch { continue; }
    cycle.events = cycle.events.filter((pending) => pending.event_id !== event.event_id);
    accepted++;
    await checkpoint(cycle);
  }
  return { accepted, failed: cycle.events.length, app_saved: cycle.app_saved, store_error: storeError,
    complete: cycle.app_saved && cycle.events.length === 0 };
}

/** Authenticated manual refresh shares source adapters with the background worker. */
export async function collectMarketData(store: MarketStore, options: CollectionOptions) {
  const cycle = await prepareMarketCycle(await store.loadAssets(), options);
  const count = cycle.prices.length;
  const result = await deliverMarketCycle(cycle, store, options);
  return { ok: result.complete, count, analytics: { accepted: result.accepted, failed: result.failed, disabled: false },
    sources: cycle.sources, app_saved: result.app_saved, timestamp: cycle.collected_at };
}
