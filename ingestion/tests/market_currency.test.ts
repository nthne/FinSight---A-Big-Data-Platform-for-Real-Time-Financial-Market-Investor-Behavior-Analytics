import assert from "node:assert/strict";
import test from "node:test";
import { quoteInAssetCurrency } from "../../src/lib/market-currency.ts";
import { ASSETS, applyMarketSnapshots } from "../../src/lib/market.ts";
import { formatMarketPrice } from "../../src/lib/currency.ts";

test("index points stay unconverted and cannot be mislabeled as currency", () => {
  const quote = { close: 23733.535, volume: 1234, currency: "PTS", source: "yahoo" };
  assert.deepEqual(quoteInAssetCurrency(quote, "PTS", NaN), { close: 23733.535, volume: 1234 });
  assert.throws(() => quoteInAssetCurrency(quote, "VND", 25000), /PTS/);
  assert.throws(() => quoteInAssetCurrency({ ...quote, currency: "USD" }, "PTS", 25000), /PTS/);
  assert.equal(formatMarketPrice(1793.14, "PTS"), "1,793.14 pts");
});

test("the frontend starts without mock quotes and ignores synthetic snapshots", () => {
  assert.equal(ASSETS.length, 0);
  applyMarketSnapshots([{ symbol: "VNRE", close: 100, source: "simulated_index", currency: "VND" },
    { symbol: "VN30", close: 1793.14, source: "kbs", currency: "PTS", timestamp: "2026-11-25T04:30:00Z" }]);
  assert.equal(ASSETS.length, 1);
  assert.equal(ASSETS[0].currency, "PTS");
  assert.equal(ASSETS[0].class, "Index");
  ASSETS.splice(0);
});

test("app prices convert USD to VND while preserving unit volumes", () => {
  const crypto = { close: 2, volume: 10, currency: "USD", source: "coingecko" };
  assert.deepEqual(quoteInAssetCurrency(crypto, "VND", 25000), { close: 50000, volume: 250000 });
  assert.equal(crypto.close, 2);
  assert.deepEqual(quoteInAssetCurrency({ ...crypto, source: "alpha_vantage" }, "VND", 25000), { close: 50000, volume: 10 });
});

test("VND quotes are not converted twice and a missing FX rate fails", () => {
  assert.deepEqual(quoteInAssetCurrency({ close: 50000, currency: "VND", source: "coingecko" }, "VND", NaN), { close: 50000, volume: null });
  assert.throws(() => quoteInAssetCurrency({ close: 2, currency: "USD", source: "coingecko" }, "VND", NaN), /USD_VND_RATE/);
});
