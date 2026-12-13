import assert from "node:assert/strict";
import test from "node:test";
import { distribution, streamingLag } from "./run_pipeline_benchmark.mjs";

test("nearest-rank p95 includes the upper tail of small measured samples", () => {
  assert.equal(distribution([1, 2, 3]).p95_ms, 3);
  const result = distribution(Array.from({ length: 100 }, (_, i) => 100 - i));
  assert.equal(result.p50_ms, 50);
  assert.equal(result.p95_ms, 95);
  assert.equal(result.max_ms, 100);
});

test("absent measurements stay absent", () => {
  assert.deepEqual(distribution([]), { samples: 0, p50_ms: null, p95_ms: null, max_ms: null });
});

test("Spark lag uses checkpointed source offsets and preserves absent topic data", () => {
  const [result] = streamingLag([{ progress: { query_name: "market_1m", timestamp: new Date(1000),
    sources: [{ end_offset: '{"quotes":{"0":10},"missing":{"1":5}}' }] } }],
    [{ topic: "quotes", partition: 0, log_end_offset: 17 }], 4000);
  assert.equal(result.progress_age_seconds, 3);
  assert.equal(result.partitions[0].lag, 7);
  assert.equal(result.partitions[1].lag, null);
});
