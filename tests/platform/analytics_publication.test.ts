import assert from "node:assert/strict";
import test from "node:test";

import { handleAnalyticsRequest } from "../../src/lib/analytics.server.ts";

type Doc = Record<string, unknown>;

function compare(left: unknown, right: unknown): number {
  if (left instanceof Date && right instanceof Date) return left.getTime() - right.getTime();
  if (typeof left === "number" && typeof right === "number") return left - right;
  return String(left).localeCompare(String(right));
}

function matches(document: Doc, filter: Doc): boolean {
  return Object.entries(filter).every(([key, condition]) => {
    if (key === "$or") return condition.some((branch: Doc) => matches(document, branch));
    const actual = document[key];
    if (condition && typeof condition === "object" && !(condition instanceof Date)) {
      return Object.entries(condition).every(([operator, value]) => {
        const order = compare(actual, value);
        if (operator === "$gt") return order > 0;
        if (operator === "$gte") return order >= 0;
        if (operator === "$lt") return order < 0;
        if (operator === "$lte") return order <= 0;
        return false;
      });
    }
    return actual === condition;
  });
}

function cursor(input: Doc[]) {
  let docs = [...input];
  return {
    sort(sortBy: Doc) {
      const [[field, direction]] = Object.entries(sortBy);
      docs.sort((a, b) => compare(a[field], b[field]) * Number(direction));
      return this;
    },
    limit(count: number) {
      docs = docs.slice(0, count);
      return this;
    },
    toArray: async () => docs,
    next: async () => docs[0] ?? null,
  };
}

function fakeDb(collections: Record<string, Doc[]>) {
  return {
    collection(name: string) {
      const docs = collections[name] ?? [];
      return {
        findOne: async (filter: Doc) => docs.find((doc) => matches(doc, filter)) ?? null,
        find: (filter: Doc) => cursor(docs.filter((doc) => matches(doc, filter))),
      };
    },
  };
}

function window(layer: string, minute: number, close: number): Doc {
  const start = new Date(Date.UTC(2026, 10, 1, 10, minute));
  const key = `mkt|AAPL|1m|${start.toISOString().replace(".000Z", "Z")}`;
  return {
    _id: `${layer}|${key}`,
    series_key: key,
    layer,
    asset_symbol: "AAPL",
    granularity: "1m",
    window_start: start,
    window_end: new Date(start.getTime() + 60_000),
    close,
    computed_at: start,
    last_event_time: start,
  };
}

test("analytics API serves only the manifest's batch version and later speed windows", async () => {
  const publicationId = "active-publication";
  const stagedId = "partial-publication";
  const cutoff = new Date(Date.UTC(2026, 10, 1, 10, 3));
  const activeDocs = [
    window("batch", 0, 300),
    window("batch", 1, 301),
    window("batch", 2, 302),
  ].map((doc) => ({
    ...doc,
    _id: `batch|${publicationId}|${doc.series_key}`,
    publication_id: publicationId,
  }));
  const stagedDoc = {
    ...activeDocs[0],
    _id: `batch|${stagedId}|${activeDocs[0].series_key}`,
    publication_id: stagedId,
    close: 999,
  };
  const series = [
    ...Array.from({ length: 6 }, (_, minute) => window("speed", minute, 100 + minute)),
    window("batch", 0, 200),
  ];
  const db = fakeDb({
    batch_publication_state: [
      {
        _id: "control",
        active_publication: {
          publication_id: publicationId,
          run_id: "nightly",
          started_at: new Date(Date.UTC(2026, 10, 1, 10)),
          completed_at: new Date(Date.UTC(2026, 10, 1, 10, 31)),
          cutoffs: { "market:1m": cutoff },
        },
      },
    ],
    asset_time_series_summary: series,
    batch_asset_time_series: [...activeDocs, stagedDoc],
  });

  const response = await handleAnalyticsRequest(
    new Request("http://localhost/api/analytics/market/series?symbol=AAPL&granularity=1m"),
    {
      authenticate: async () => ({ userId: "viewer", isAdmin: async () => false }),
      database: async () => db as never,
      userSalt: null,
      now: () => new Date(Date.UTC(2026, 10, 1, 11)),
    },
  );
  const body = await response.json();

  assert.equal(response.status, 200);
  assert.deepEqual(
    body.data.points.map((point: Doc) => point.close),
    [300, 301, 302, 103, 104, 105],
  );
  assert.equal(body.meta.source.publication_id, publicationId);
  assert.equal(
    body.data.points.some((point: Doc) => point.close === 999 || point.close === 200),
    false,
  );
});
