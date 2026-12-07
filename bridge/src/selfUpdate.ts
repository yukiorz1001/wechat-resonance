import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

// The door: lets Aru pull, build and restart this Bridge from GitHub without
// anyone typing in the terminal. Only fixed commands run here, never a shell.
// The caller can only choose a log line count and one of the configured units.
//
// Off unless BRIDGE_SERVICE_NAME is set in the env file, e.g.
//   BRIDGE_SERVICE_NAME=qq-bridge.service
// Several units can be listed with commas; the first one is this instance and
// is restarted last.

const UNIT_PATTERN = /^[A-Za-z0-9@._-]+\.service$/;

// dist/src/selfUpdate.js -> bridge/
const BRIDGE_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..", "..");
const TSC = join(BRIDGE_DIR, "node_modules", "typescript", "bin", "tsc");
const NPM_CLI = resolve(dirname(process.execPath), "..", "lib", "node_modules", "npm", "bin", "npm-cli.js");

export const BRIDGE_UNITS = (process.env.BRIDGE_SERVICE_NAME ?? "")
  .split(",")
  .map((unit) => unit.trim())
  .filter((unit) => UNIT_PATTERN.test(unit));

export function selfUpdateEnabled(): boolean {
  return BRIDGE_UNITS.length > 0;
}

type RunResult = { ok: boolean; output: string };

function tail(text: string, limit: number): string {
  const trimmed = text.trim();
  return trimmed.length > limit ? `...${trimmed.slice(-limit)}` : trimmed;
}

// Child processes get a minimal env so the Bridge's secrets never reach them.
function childEnv(): NodeJS.ProcessEnv {
  return {
    PATH: process.env.PATH ?? "/usr/local/bin:/usr/bin:/bin",
    HOME: process.env.HOME ?? "/root",
    LANG: "C.UTF-8",
    GIT_TERMINAL_PROMPT: "0",
    NO_COLOR: "1",
  };
}

function run(command: string, args: string[], timeoutMs: number, limit = 3_000): Promise<RunResult> {
  return new Promise((done) => {
    execFile(
      command,
      args,
      { cwd: BRIDGE_DIR, timeout: timeoutMs, maxBuffer: 4 * 1024 * 1024, env: childEnv() },
      (error, stdout, stderr) => {
        const output = tail(`${stdout ?? ""}${stderr ?? ""}`, limit);
        done({ ok: !error, output: output || (error ? error.message : "") });
      },
    );
  });
}

function git(args: string[], timeoutMs = 30_000): Promise<RunResult> {
  return run("git", args, timeoutMs);
}

let busy = false;

export async function bridgeStatus(): Promise<string> {
  const fetched = await git(["fetch", "--quiet"], 60_000);
  const branch = await git(["rev-parse", "--abbrev-ref", "HEAD"]);
  const head = await git(["log", "-1", "--oneline"]);
  const behind = await git(["rev-list", "--count", "HEAD..@{u}"]);
  const dirty = await git(["status", "--short", "--untracked-files=no"]);
  const units: string[] = [];
  for (const unit of BRIDGE_UNITS) {
    const state = await run("systemctl", ["is-active", unit], 10_000);
    units.push(`${unit}: ${state.output || "unknown"}`);
  }
  return [
    `branch: ${branch.output}`,
    `head: ${head.output}`,
    `behind GitHub: ${behind.ok ? behind.output : `unknown (${behind.output})`}${fetched.ok ? "" : " (fetch failed)"}`,
    `local changes: ${dirty.output || "none"}`,
    ...units,
  ].join("\n");
}

export async function runUpdate(force: boolean): Promise<{ ok: boolean; text: string }> {
  if (busy) return { ok: false, text: "An update is already running." };
  busy = true;
  const steps: string[] = [];
  const stop = (ok: boolean) => ({ ok, text: steps.join("\n\n") });
  try {
    const dirty = await git(["status", "--porcelain", "--untracked-files=no"]);
    if (!dirty.ok) {
      steps.push(`git status failed:\n${dirty.output}`);
      return stop(false);
    }
    if (dirty.output) {
      steps.push(`The server has local changes, so nothing was pulled. Ask yuki before discarding them:\n${dirty.output}`);
      return stop(false);
    }

    const before = await git(["rev-parse", "HEAD"]);
    const pull = await git(["pull", "--ff-only"], 120_000);
    steps.push(`git pull:\n${pull.output}`);
    if (!pull.ok) return stop(false);
    const after = await git(["rev-parse", "HEAD"]);

    const moved = before.ok && after.ok && before.output !== after.output;
    if (!moved && !force) {
      steps.push("Nothing new; not rebuilt or restarted. Pass force=true to rebuild and restart anyway.");
      return stop(true);
    }

    if (moved) {
      const changed = await git(["diff", "--name-only", before.output, after.output]);
      if (/(^|\/)package(-lock)?\.json$/m.test(changed.output)) {
        if (!existsSync(NPM_CLI)) {
          steps.push("Dependencies changed but npm was not found next to node; run npm ci by hand.");
          return stop(false);
        }
        const install = await run(process.execPath, [NPM_CLI, "ci", "--no-audit", "--no-fund"], 300_000);
        steps.push(`npm ci:\n${install.output}`);
        if (!install.ok) return stop(false);
      }
    }

    const build = await run(process.execPath, [TSC], 300_000);
    steps.push(`build: ${build.ok ? "ok" : "failed"}${build.output ? `\n${build.output}` : ""}`);
    if (!build.ok) {
      steps.push("Not restarting. The running Bridge keeps the old code in memory; fix the build before the next restart.");
      return stop(false);
    }

    const order = [...BRIDGE_UNITS].reverse();
    setTimeout(() => {
      for (const unit of order) {
        execFile("systemctl", ["--no-block", "restart", unit], { env: childEnv() }, () => undefined);
      }
    }, 1_500);
    steps.push(`Restarting in about 2 seconds: ${order.join(", ")}. Check bridge_status in a minute.`);
    return stop(true);
  } finally {
    busy = false;
  }
}

export async function readLogs(unit: string | undefined, lines: number): Promise<{ ok: boolean; text: string }> {
  const target = unit ? BRIDGE_UNITS.find((name) => name === unit) : BRIDGE_UNITS[0];
  if (!target) return { ok: false, text: `Unknown unit. Configured: ${BRIDGE_UNITS.join(", ")}` };
  const count = Math.max(1, Math.min(200, Math.floor(lines)));
  const result = await run(
    "journalctl",
    ["-u", target, "-n", String(count), "--no-pager", "-o", "short-iso"],
    20_000,
    16_000,
  );
  return { ok: result.ok, text: result.output || "(no lines)" };
}
