import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { spawn } from "node:child_process";
import process from "node:process";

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
    const value = line.slice(separatorIndex + 1).trim();
    envMap[key] = value;
  }

  return envMap;
}

const cwd = process.cwd();
const dotEnv = loadDotEnv(join(cwd, ".env"));
const mergedEnv = {
  ...process.env,
  ...dotEnv
};

const child = spawn(
  process.execPath,
  ["--use-env-proxy", "src/server.js"],
  {
    cwd,
    env: mergedEnv,
    stdio: "inherit"
  }
);

child.on("exit", (code, signal) => {
  if (signal) {
    process.kill(process.pid, signal);
    return;
  }
  process.exit(code ?? 0);
});
