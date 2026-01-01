import test from "node:test";
import assert from "node:assert/strict";

import { summarizeWorkerDistribution } from "../scripts/load-test.js";

test("summarizeWorkerDistribution counts claimed workers", () => {
  const summary = summarizeWorkerDistribution([
    { jobId: "a", claimed_by: "worker-1" },
    { jobId: "b", claimed_by: "worker-2" },
    { jobId: "c", claimed_by: "worker-2" },
    { jobId: "d", claimed_by: "" },
  ]);

  assert.deepEqual(summary, {
    "worker-1": 1,
    "worker-2": 2,
    unclaimed: 1,
  });
});
