/** Convert a provider quote for the app store; analytical events keep raw units. */
export function quoteInAssetCurrency(
  price: { close: number; volume?: number | null; currency: string; source: string },
  assetCurrency: string | null,
  usdVndRate: number,
) {
  const target = (assetCurrency ?? price.currency).toUpperCase();
  if (price.currency === "PTS" || target === "PTS") {
    if (price.currency !== "PTS" || target !== "PTS") throw new Error("Index points require PTS asset metadata");
    return { close: price.close, volume: price.volume ?? null };
  }
  if (price.currency === target) return { close: price.close, volume: price.volume ?? null };
  if (price.currency !== "USD" || target !== "VND") {
    throw new Error(`Unsupported market currency conversion: ${price.currency} to ${target}`);
  }
  if (!Number.isFinite(usdVndRate) || usdVndRate <= 0) {
    throw new Error("USD_VND_RATE must contain a verified positive reference rate");
  }
  return {
    close: +(price.close * usdVndRate).toFixed(4),
    volume: price.source === "coingecko" && price.volume != null
      ? +(price.volume * usdVndRate).toFixed(4) : price.volume ?? null,
  };
}
