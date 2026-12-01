import assert from "node:assert/strict";
import test from "node:test";

import { renderPlatformMetrics } from "../../src/lib/platform-metrics.server.ts";

type Doc = Record<string, unknown>;

function cursor(docs: Doc[]) {
  return {
    sort: () => cursor(docs),
    limit: (n: number) => cursor(docs.slice(0, n)),
    next: async () => docs[0] ?? null,
    toArray: async () => docs,
  };
}

/** Just enough of the MongoDB Db API for renderPlatformMetrics. */
function fakeDb(collections: Record<string, Doc[]>) {
  return {
    command: async () => ({ ok: 1 }),
    collection(name: string) {
      const docs = collections[name] ?? [];
      return {
        aggregate: () => cursor(docs.filter((d) => d.kind === "progress")),
        find: (filter: Doc = {}) =>
          cursor(filter.kind ? docs.filter((d) => d.kind === filter.kind) : docs),
        findOne: async (filter: Doc = {}) => docs.find((doc) => doc._id === filter._id) ?? null,
      };
    },
  };
}

test("platform metrics export the latest batch run and the Lambda cutoffs", async () => {
  const completed = new Date("2026-11-23T01:42:00Z");
  const metrics = await renderPlatformMetrics(
    fakeDb({
      pipeline_quality_metrics: [
        {
          kind: "batch_run",
          query_name: "market_batch",
          completed_at: completed,
          duration_seconds: 431.5,
          input_rows: 1061388,
          silver_rows: 1061378,
          rejected_rows: 10,
          price_outlier_rows: 203,
        },
      ],
      lambda_state: [{ _id: "market:1m", batch_cutoff: new Date("2026-11-22T23:30:00Z") }],
    }) as never,
  );

  assert.match(
    metrics,
    new RegExp(`finsight_batch_last_success_timestamp_seconds ${completed.getTime() / 1000}`),
  );
  assert.match(metrics, /finsight_batch_duration_seconds 431.5/);
  assert.match(metrics, /finsight_batch_rows\{stage="input"\} 1061388/);
  assert.match(metrics, /finsight_batch_rows\{stage="rejected"\} 10/);
  assert.match(metrics, /finsight_batch_rows\{stage="price_outlier"\} 203/);
  assert.match(
    metrics,
    /finsight_lambda_batch_cutoff_timestamp_seconds\{dataset="market:1m"\} 1795390200/,
  );
});

test("platform metrics stay valid before the first batch run", async () => {
  const metrics = await renderPlatformMetrics(fakeDb({}) as never);
  assert.match(metrics, /finsight_mongodb_up 1/);
  assert.doesNotMatch(metrics, /^finsight_batch_duration_seconds /m);
  assert.match(metrics, /# TYPE finsight_batch_rows gauge/);
});

test("platform metrics report only the atomically active publication", async () => {
  const completed = new Date("2026-11-24T01:42:00Z");
  const cutoff = new Date("2026-11-24T00:30:00Z");
  const metrics = await renderPlatformMetrics(
    fakeDb({
      pipeline_quality_metrics: [
        {
          kind: "batch_run",
          completed_at: new Date("2026-11-25T01:42:00Z"),
          input_rows: 999,
        },
      ],
      lambda_state: [{ _id: "market:1m", batch_cutoff: new Date("2026-11-25T00:00:00Z") }],
      batch_publication_state: [
        {
          _id: "control",
          active_publication: {
            publication_id: "active-v2",
            run_id: "batch-v2",
            started_at: new Date("2026-11-24T00:00:00Z"),
            completed_at: completed,
            duration_seconds: 12.5,
            input_rows: 20,
            silver_rows: 18,
            rejected_rows: 2,
            price_outlier_rows: 1,
            cutoffs: { "market:1m": cutoff },
          },
        },
      ],
    }) as never,
  );

  assert.match(
    metrics,
    new RegExp(`finsight_batch_last_success_timestamp_seconds ${completed.getTime() / 1000}`),
  );
  assert.match(metrics, /finsight_batch_rows\{stage="input"\} 20/);
  assert.match(
    metrics,
    new RegExp(
      `finsight_lambda_batch_cutoff_timestamp_seconds\\{dataset="market:1m"\\} ${cutoff.getTime() / 1000}`,
    ),
  );
  assert.doesNotMatch(metrics, /finsight_batch_rows\{stage="input"\} 999/);
});
