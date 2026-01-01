const DEFAULT_WORKER_COUNT = 2;

function positiveInt(value, fallback) {
  const parsed = Number.parseInt(String(value ?? ""), 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export function buildWorkerSpecs(env) {
  const count = positiveInt(env.WORKER_COUNT, DEFAULT_WORKER_COUNT);
  const specs = [];
  for (let index = 1; index <= count; index += 1) {
    const consumer = count === 1 && env.WORKER_CONSUMER ? env.WORKER_CONSUMER : `worker-${index}`;
    specs.push({
      name: `Python Worker ${consumer}`,
      consumer,
      env: {
        WORKER_CONSUMER: consumer,
      },
    });
  }
  return specs;
}
