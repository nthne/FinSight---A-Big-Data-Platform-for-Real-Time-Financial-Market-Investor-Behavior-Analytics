export interface ActiveBatchPublication {
  publication_id: string;
  run_id: string;
  cutoffs: Record<string, Date | null>;
  [key: string]: unknown;
}

export function parseActiveBatchPublication(value: unknown): ActiveBatchPublication | null {
  if (value === undefined || value === null) return null;
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("Active batch publication manifest is malformed");
  }
  const manifest = value as Record<string, unknown>;
  const cutoffs = manifest.cutoffs;
  if (
    typeof manifest.publication_id !== "string" ||
    typeof manifest.run_id !== "string" ||
    !(manifest.started_at instanceof Date) ||
    !(manifest.completed_at instanceof Date) ||
    !cutoffs ||
    typeof cutoffs !== "object" ||
    Array.isArray(cutoffs) ||
    Object.keys(cutoffs).length === 0 ||
    Object.values(cutoffs).some((cutoff) => cutoff !== null && !(cutoff instanceof Date))
  ) {
    throw new Error("Active batch publication manifest is malformed");
  }
  return manifest as ActiveBatchPublication;
}
