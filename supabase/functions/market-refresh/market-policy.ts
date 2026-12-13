// Shared, auditable reference snapshot for hosted refresh and local collection.
// This is a dated reference, not a claim about today's live exchange rate.
export const MARKET_FX_REFERENCE = Object.freeze({
  rate: 25829, date: "2026-11-24", source: "frankfurter-reference",
});

export function requireMatchingFxReference(rate: number, date?: string, source?: string) {
  if (rate !== MARKET_FX_REFERENCE.rate || date !== MARKET_FX_REFERENCE.date || source !== MARKET_FX_REFERENCE.source) {
    throw new Error("FX_REFERENCE_MISMATCH: configure the shared dated USD/VND snapshot");
  }
  return MARKET_FX_REFERENCE;
}

// A provider observation keeps the same identity across polls and collectors.
export function coinGeckoObservationTime(value: unknown): string | null {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0 || value > 253402300799) return null;
  return new Date(value * 1000).toISOString();
}
