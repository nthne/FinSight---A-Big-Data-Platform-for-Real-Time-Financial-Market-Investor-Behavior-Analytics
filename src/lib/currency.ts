export function formatVnd(value: number, maximumFractionDigits = 0) {
  return `VND ${value.toLocaleString("en-US", {
    maximumFractionDigits,
  })}`;
}

export const DISPLAY_CURRENCY = "VND";

export function formatMarketPrice(value: number, currency = "VND", maximumFractionDigits = 2) {
  if (currency === "PTS") return `${value.toLocaleString("en-US", { maximumFractionDigits })} pts`;
  return formatVnd(value, maximumFractionDigits);
}
