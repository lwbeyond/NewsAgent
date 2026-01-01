import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { spawn } from "node:child_process";
import process from "node:process";
import { buildWorkerSpecs } from "./worker-processes.js";

function loadDotEnv(filePath) {
  const envMap = {};
  if (!existsSync(filePath)) {
    return envMap;
  }

  const content = readFileSync(filePath, "utf8");
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) {
      continue;
    }

    const separatorIndex = line.indexOf("=");
    if (separatorIndex === -1) {
      continue;
    }

    const key = line.slice(0, separatorIndex).trim();
    let value = line.slice(separatorIndex + 1).trim();
    if ((value.startsWith("\"") && value.endsWith("\"")) || (value.startsWith("'") && value.endsWith("'"))) {
      value = value.slice(1, -1);
    }
    envMap[key] = value;
  }

  return envMap;
}

const cwd = process.cwd();
const dotEnvPath = join(cwd, ".env");
const dotEnv = loadDotEnv(dotEnvPath);
const baseEnv = {
  ...process.env,
  ...dotEnv
};
const mergedEnv = {
  ...baseEnv,
  GOCACHE: baseEnv.GOCACHE || join(cwd, ".gocache"),
  PYTHONUNBUFFERED: baseEnv.PYTHONUNBUFFERED || "1"
};

mkdirSync(mergedEnv.GOCACHE, { recursive: true });

const gatewayPort = mergedEnv.GATEWAY_PORT || "8080";
const pythonPath = existsSync(join(cwd, ".venv", "Scripts", "python.exe"))
  ? join(cwd, ".venv", "Scripts", "python.exe")
  : "python";

const children = [];
let shuttingDown = false;

function log(message) {
  console.log(`[dev] ${message}`);
}

function spawnService(name, command, args, options = {}) {
  log(`starting ${name}: ${command} ${args.join(" ")}`);
  const child = spawn(command, args, {
    cwd: options.cwd || cwd,
    env: {
      ...mergedEnv,
      ...(options.env || {})
    },
    stdio: "inherit",
    shell: false
  });

  child.on("exit", (code, signal) => {
    if (shuttingDown) {
      return;
    }
    if (signal) {
      log(`${name} exited by signal ${signal}`);
    } else {
      log(`${name} exited with code ${code}`);
    }
    if (options.critical === false) {
      if (options.restart) {
        const delayMs = options.restartDelayMs || 3000;
        log(`${name} will restart in ${delayMs}ms. The web UI stays available while the worker is recovering.`);
        setTimeout(() => {
          if (!shuttingDown) {
            spawnService(name, command, args, options);
          }
        }, delayMs);
      } else {
        log(`${name} is not critical for serving the static UI. Check Redis and worker logs before submitting jobs.`);
      }
      return;
    }
    shutdown(code || 1);
  });

  child.on("error", (error) => {
    log(`${name} failed to start: ${error.message}`);
    if (options.critical === false) {
      return;
    }
    shutdown(1);
  });

  children.push(child);
  return child;
}

function runOnce(name, command, args, options = {}) {
  return new Promise((resolve) => {
    log(`checking ${name}: ${command} ${args.join(" ")}`);
    const child = spawn(command, args, {
      cwd: options.cwd || cwd,
      env: mergedEnv,
      stdio: "inherit",
      shell: false
    });

    child.on("exit", (code) => resolve(code ?? 1));
    child.on("error", (error) => {
      log(`${name} unavailable: ${error.message}`);
      resolve(1);
    });
  });
}

async function ensureRedis() {
  if (mergedEnv.SKIP_DOCKER_REDIS === "true") {
    log("SKIP_DOCKER_REDIS=true, assuming Redis is already running.");
    return;
  }

  const code = await runOnce("redis container", "docker", ["compose", "up", "-d", "redis"]);
  if (code !== 0) {
    log("Docker Redis was not started. Start Redis manually on REDIS_ADDR, then rerun if the gateway/worker cannot connect.");
  }
}

function shutdown(code = 0) {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;

  for (const child of children) {
    if (!child.killed) {
      child.kill();
    }
  }
  process.exit(code);
}

process.on("SIGINT", () => shutdown(0));
process.on("SIGTERM", () => shutdown(0));

await ensureRedis();

if (existsSync(dotEnvPath)) {
  log(`loaded .env from ${dotEnvPath}. Restart this script after editing .env.`);
} else {
  log("no .env found; using process environment and built-in defaults.");
}
log(
  `runtime config: LLM_BACKEND=${mergedEnv.LLM_BACKEND || "mock"}, LLM_REAL_CALL_BUDGET=${mergedEnv.LLM_REAL_CALL_BUDGET || "0"}, ` +
    `LLM_API_KEY=${mergedEnv.LLM_API_KEY || mergedEnv.SILICONFLOW_API_KEY ? "set" : "missing"}, ` +
    `IMAGE_BACKEND=${mergedEnv.IMAGE_BACKEND || "prompt_only"}, WORKER_COUNT=${mergedEnv.WORKER_COUNT || "2"}`
);

spawnService("Go Gateway", "go", ["run", "./cmd/server"], {
  cwd: join(cwd, "gateway"),
  critical: true
});

for (const worker of buildWorkerSpecs(mergedEnv)) {
  spawnService(worker.name, pythonPath, ["worker/main.py"], {
    critical: false,
    restart: true,
    restartDelayMs: 5000,
    env: worker.env
  });
}

log(`user app: http://localhost:${gatewayPort}/app/`);
log(`ops panel: http://localhost:${gatewayPort}/ops/`);
log("press Ctrl+C to stop gateway and worker.");
