import { pathToFileURL } from "node:url";

const DEFAULT_URL = "http://localhost:8080";

function arg(name, fallback) {
  const index = process.argv.indexOf(`--${name}`);
  if (index === -1 || index + 1 >= process.argv.length) return fallback;
  return process.argv[index + 1];
}

function intArg(name, fallback) {
  const value = Number.parseInt(arg(name, String(fallback)), 10);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

function boolArg(name, fallback) {
  const value = arg(name, String(fallback)).toLowerCase();
  return ["1", "true", "yes", "on"].includes(value);
}

async function createJob(options, userIndex, jobIndex) {
  const clientId = `load-user-${userIndex}`;
  const payload = {
    url: "",
    title: `Load test user ${userIndex} job ${jobIndex}`,
    text: `Concurrency validation payload from ${clientId}. This job checks that independent client_id values can submit at the same time.`,
    image_urls: [],
    style: "skill_contract",
    agent_mode: options.agentMode,
    client_id: clientId,
    enable_rag: false,
    enable_reddit: options.reddit,
    enable_exact_cache: options.cache,
    enable_semantic_cache: options.cache,
    generate_images: false,
  };
  const response = await fetch(`${options.baseUrl}/api/jobs`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload),
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || `create failed for ${clientId}`);
  return { clientId, jobId: body.job_id };
}

async function waitJob(options, job) {
  const started = Date.now();
  for (;;) {
    const response = await fetch(`${options.baseUrl}/api/jobs/${job.jobId}`);
    const body = await response.json().catch(() => ({}));
    const status = body.status || "unknown";
    if (["completed", "failed", "dead_lettered"].includes(status)) {
      return {
        ...job,
        status,
        latency_ms: body.latency_ms || "",
        llm_mode: body.llm_mode || "",
        cache_hit: body.cache_hit || "",
        claimed_by: body.claimed_by || "",
        elapsed_ms: Date.now() - started,
      };
    }
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }
}

export function summarizeWorkerDistribution(results) {
  return results.reduce((counts, item) => {
    const worker = item.claimed_by || "unclaimed";
    counts[worker] = (counts[worker] || 0) + 1;
    return counts;
  }, {});
}

async function main() {
  const options = {
    baseUrl: arg("base-url", DEFAULT_URL).replace(/\/$/, ""),
    users: intArg("users", 2),
    jobsPerUser: intArg("jobs", 1),
    agentMode: arg("agent-mode", "mock"),
    cache: boolArg("cache", false),
    reddit: boolArg("reddit", false),
  };

  const creations = [];
  for (let user = 1; user <= options.users; user += 1) {
    for (let job = 1; job <= options.jobsPerUser; job += 1) {
      creations.push(createJob(options, user, job));
    }
  }

  const created = await Promise.all(creations);
  const results = await Promise.all(created.map((job) => waitJob(options, job)));
  console.table(results);
  console.log("Worker distribution:");
  console.table(
    Object.entries(summarizeWorkerDistribution(results)).map(([worker, count]) => ({
      worker,
      count,
    })),
  );

  const failed = results.filter((item) => item.status !== "completed");
  if (failed.length) {
    process.exitCode = 1;
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await main();
}
