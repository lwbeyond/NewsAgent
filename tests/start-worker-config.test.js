import test from "node:test";
import assert from "node:assert/strict";

import { buildWorkerSpecs } from "../scripts/worker-processes.js";

test("buildWorkerSpecs defaults to two python workers", () => {
  const specs = buildWorkerSpecs({});

  assert.deepEqual(
    specs.map((item) => item.consumer),
    ["worker-1", "worker-2"],
  );
  assert.equal(specs.length, 2);
});

test("buildWorkerSpecs allows a single worker for local debugging", () => {
  const specs = buildWorkerSpecs({ WORKER_COUNT: "1" });

  assert.deepEqual(
    specs.map((item) => item.consumer),
    ["worker-1"],
  );
});
