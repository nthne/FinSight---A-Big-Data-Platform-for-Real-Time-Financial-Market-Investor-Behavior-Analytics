import assert from "node:assert/strict";
import test from "node:test";

import {
  buildMarketQuoteEvent,
  publishMarketQuoteEvents,
} from "../../supabase/functions/market-refresh/analytics.ts";

const asset = { symbol: "AAPL", currency: "VND", provider_symbol: "AAPL" };
const price = {
  symbol: "AAPL",
  close: 4_900_000,
  source: "yahoo",
  volume: 123,
  timestamp: "2026-10-16T10:00:00.000Z",
};

test("builds stable provider event IDs", async () => {
  const first = await buildMarketQuoteEvent(price, asset, "2026-10-16T10:01:00.000Z");
  const retry = await buildMarketQuoteEvent(price, asset, "2026-10-16T10:02:00.000Z");
  assert.equal(first.event_id, retry.event_id);
  assert.equal(first.payload.currency, "VND");
  assert.equal(first.asset_symbol, "AAPL");
});

test("keeps gateway credentials outside event bodies", async () => {
  let requestBody = "";
  const result = await publishMarketQuoteEvents({
    prices: [price],
    assets: new Map([["AAPL", asset]]),
    ingestionTime: "2026-10-16T10:01:00.000Z",
    gatewayUrl: "https://ingestion.internal/",
    gatewayToken: "server-secret",
    fetchImpl: async (_input, init) => {
      requestBody = String(init?.body);
      assert.equal(new Headers(init?.headers).get("x-ingestion-token"), "server-secret");
      return new Response(null, { status: 202 });
    },
  });
  assert.deepEqual(result, { accepted: 1, failed: 0, disabled: false });
  assert.equal(requestBody.includes("server-secret"), false);
});

test("stays disabled until server secrets are configured", async () => {
  const result = await publishMarketQuoteEvents({
    prices: [price],
    assets: new Map([["AAPL", asset]]),
    ingestionTime: "2026-10-16T10:01:00.000Z",
  });
  assert.deepEqual(result, { accepted: 0, failed: 0, disabled: true });
});

import { buildMarketQuoteEvent as localEvent } from "../producers/app_event_producer.ts";
import { MARKET_FX_REFERENCE, requireMatchingFxReference, coinGeckoObservationTime } from "../../supabase/functions/market-refresh/market-policy.ts";

test("hosted and local events share raw currency and canonical provider identity", async () => {
  const asset = { symbol: "BTC", currency: "VND", provider_symbol: "bitcoin" };
  const p = { symbol: "BTC", close: 48000, volume: 123, source: "coingecko", currency: "USD", timestamp: "2026-12-13T18:25:00Z" };
  const hosted = await buildMarketQuoteEvent(p, asset, "2026-12-13T18:25:10.000Z");
  const local = localEvent({ ...p, providerSymbol: "bitcoin" }, "2026-12-13T18:26:10.000Z");
  assert.equal(hosted.event_id, local.event_id);
  assert.deepEqual(hosted.payload, local.payload);
  assert.equal(hosted.payload.currency, "USD");
});
test("the shared dated FX snapshot rejects drift and missing provider time", () => {
  assert.equal(requireMatchingFxReference(25829, "2026-11-24", "frankfurter-reference"), MARKET_FX_REFERENCE);
  assert.throws(() => requireMatchingFxReference(26000, "2026-11-24", "frankfurter-reference"), /FX_REFERENCE_MISMATCH/);
  assert.equal(coinGeckoObservationTime(1760000000), new Date(1760000000000).toISOString());
  assert.equal(coinGeckoObservationTime(undefined), null);
});
