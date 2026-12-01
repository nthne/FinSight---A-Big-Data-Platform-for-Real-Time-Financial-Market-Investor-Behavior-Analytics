import assert from "node:assert/strict";
import test from "node:test";

import { createAnalyticsMongoClient } from "../../src/lib/mongo.server.ts";

test("analytics MongoDB client forces primary reads over URI preferences", async () => {
  const client = createAnalyticsMongoClient("mongodb://localhost/?readPreference=secondary");
  try {
    assert.equal(client.readPreference.mode, "primary");
  } finally {
    await client.close();
  }
});
