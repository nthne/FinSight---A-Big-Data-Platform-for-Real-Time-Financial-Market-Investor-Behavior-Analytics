// Real market snapshots shared across pages.
export type AssetClass = "Equity" | "Crypto" | "Commodity" | "ETF" | "Index";

export interface Asset {
  symbol: string;
  name: string;
  class: AssetClass;
  exchange: string;
  price: number;
  change: number; // % since prev close
  change1w?: number;
  change1m?: number;
  change1y?: number;
  currency: string;
  sector?: string;
  marketCap?: string;
  peRatio?: number;
  dividendYield?: number;
  beta?: number;
  high52w?: number;
  low52w?: number;
  volume?: string;
  logoUrl?: string;
  description: string;
  fundamentals?: { label: string; value: string }[];
  news?: { date: string; title: string; source: string }[];
  dataSource?: string;
  lastUpdated?: string;
}

export interface MarketSnapshot {
  symbol: string;
  name?: string | null;
  assetType?: string | null;
  currency?: string | null;
  exchange?: string | null;
  close: number;
  previousClose?: number | null;
  changePercent?: number | null;
  changePercent1w?: number | null;
  changePercent1m?: number | null;
  changePercent1y?: number | null;
  volume?: number | null;
  high52w?: number | null;
  low52w?: number | null;
  beta?: number | null;
  source?: string | null;
  timestamp?: string | null;
}

export interface MarketHistoryPoint {
  t: string | number;
  p: number;
  v: number | null;
}

export type Timeframe = "1D" | "1W" | "1M" | "1Y";

// Populated only by verified provider snapshots; no seeded quote fallback.
export const ASSETS: Asset[] = [];

export function getAsset(symbol: string): Asset | undefined {
  return ASSETS.find((a) => a.symbol.toLowerCase() === symbol.toLowerCase());
}

export function getTimeframeChange(asset: Asset | undefined, timeframe: Timeframe) {
  if (!asset) return 0;
  switch (timeframe) {
    case "1W":
      return asset.change1w ?? asset.change;
    case "1M":
      return asset.change1m ?? asset.change;
    case "1Y":
      return asset.change1y ?? asset.change;
    case "1D":
    default:
      return asset.change;
  }
}

export const REALTIME_SYMBOLS = new Set([
  "AAPL",
  "MSFT",
  "TSLA",
  "NVDA",
  "GOOGL",
  "AMZN",
  "VCB",
  "BID",
  "CTG",
  "ACB",
  "HPG",
  "FPT",
  "MWG",
  "VHM",
  "GAS",
  "VIC",
  "VNM",
  "GLD",
  "GOLD",
  "BTC",
  "ETH",
  "VN30",
  "VNINDEX",
  "NASDAQ",
]);

export function getRealtimeAssets() {
  return ASSETS.filter((asset) => REALTIME_SYMBOLS.has(asset.symbol));
}

export function applyMarketSnapshots(snapshots: MarketSnapshot[]) {
  for (const snapshot of snapshots) {
    const symbol = snapshot.symbol.toUpperCase();
    if (symbol === "VNRE" || ["simulation", "simulated_index", "mock", "seed", "synthetic"].includes(snapshot.source ?? "")) continue;
    if (!Number.isFinite(snapshot.close) || snapshot.close <= 0) continue;
    const existing = getAsset(symbol);
    const previous = snapshot.previousClose ?? existing?.price ?? snapshot.close;
    const change =
      snapshot.changePercent != null
        ? +snapshot.changePercent.toFixed(2)
        : previous
          ? +(((snapshot.close - previous) / previous) * 100).toFixed(2)
          : 0;
    const volume = snapshot.volume != null ? formatVolume(snapshot.volume) : existing?.volume;

    if (existing) {
      existing.price = snapshot.close;
      existing.change = change;
      if (snapshot.changePercent1w != null)
        existing.change1w = +snapshot.changePercent1w.toFixed(2);
      if (snapshot.changePercent1m != null)
        existing.change1m = +snapshot.changePercent1m.toFixed(2);
      if (snapshot.changePercent1y != null)
        existing.change1y = +snapshot.changePercent1y.toFixed(2);
      existing.currency = snapshot.currency ?? existing.currency;
      existing.class = existing.currency === "PTS" ? "Index" : mapAssetType(snapshot.assetType);
      if (snapshot.exchange) existing.exchange = snapshot.exchange;
      if (volume) existing.volume = volume;
      if (snapshot.high52w != null) existing.high52w = snapshot.high52w;
      if (snapshot.low52w != null) existing.low52w = snapshot.low52w;
      if (snapshot.beta != null) existing.beta = +snapshot.beta.toFixed(2);
      existing.dataSource = snapshot.source ?? existing.dataSource;
      existing.lastUpdated = snapshot.timestamp ?? existing.lastUpdated;
      continue;
    }

    ASSETS.push({
      symbol,
      name: snapshot.name ?? symbol,
      class: snapshot.currency === "PTS" ? "Index" : mapAssetType(snapshot.assetType),
      exchange: snapshot.exchange ?? "Market",
      price: snapshot.close,
      change,
      change1w: snapshot.changePercent1w != null ? +snapshot.changePercent1w.toFixed(2) : undefined,
      change1m: snapshot.changePercent1m != null ? +snapshot.changePercent1m.toFixed(2) : undefined,
      change1y: snapshot.changePercent1y != null ? +snapshot.changePercent1y.toFixed(2) : undefined,
      currency: snapshot.currency ?? "VND",
      sector: sectorFor(symbol),
      volume,
      high52w: snapshot.high52w ?? undefined,
      low52w: snapshot.low52w ?? undefined,
      beta: snapshot.beta ?? undefined,
      description: symbol === "GOLD" ? "COMEX gold futures (GC=F), quoted per troy ounce and displayed in VND."
        : snapshot.currency === "PTS" ? `${snapshot.name ?? symbol} benchmark, measured in index points.`
        : `${snapshot.name ?? symbol} market data from ${snapshot.source ?? "provider"}.`,
      dataSource: snapshot.source ?? undefined,
      lastUpdated: snapshot.timestamp ?? undefined,
    });
  }
}

function mapAssetType(assetType?: string | null): AssetClass {
  switch (assetType) {
    case "crypto":
      return "Crypto";
    case "commodity":
    case "real_estate":
      return "Commodity";
    case "etf":
      return "ETF";
    default:
      return "Equity";
  }
}

function formatVolume(volume: number) {
  if (volume >= 1_000_000_000) return `${(volume / 1_000_000_000).toFixed(1)}B`;
  if (volume >= 1_000_000) return `${(volume / 1_000_000).toFixed(1)}M`;
  if (volume >= 1_000) return `${(volume / 1_000).toFixed(1)}K`;
  return volume.toFixed(0);
}

const SECTORS: Record<string, string> = {
  VCB: "Banking", BID: "Banking", CTG: "Banking", ACB: "Banking",
  VIC: "Real Estate", VHM: "Real Estate", VNM: "Consumer Staples", HPG: "Materials",
  FPT: "Technology", MWG: "Consumer Discretionary", GAS: "Energy",
  AAPL: "Technology", MSFT: "Technology", NVDA: "Technology", GOOGL: "Technology",
  TSLA: "Consumer Discretionary", AMZN: "Consumer Discretionary", BTC: "Crypto", ETH: "Crypto",
  GLD: "ETF", GOLD: "Precious Metals", VN30: "Index", VNINDEX: "Index", NASDAQ: "Index",
};
function sectorFor(symbol: string) { return SECTORS[symbol]; }
