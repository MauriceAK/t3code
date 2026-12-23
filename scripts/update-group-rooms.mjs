#!/usr/bin/env node
/**
 * Fast-forward updates a Group Chat Rooms fork checkout (`feat/group-chat-rooms`),
 * rebuilds `t3` only when new commits arrive, and cleanly restarts the isolated server.
 *
 * Usage:
 *   node scripts/update-group-rooms.mjs --base-dir ~/.t3-group-rooms-client --port 3785 [--remote origin] [--branch feat/group-chat-rooms] [--force]
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

const REPO_DIR = NodePath.resolve(NodePath.dirname(NodeURL.fileURLToPath(import.meta.url)), "..");

function parseArgs(argv) {
  const args = {
    baseDir: NodePath.join(NodeOS.homedir(), ".t3-group-rooms-client"),
    port: 3785,
    host: "127.0.0.1",
    remote: "origin",
    branch: "feat/group-chat-rooms",
    force: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--base-dir" && argv[i + 1]) {
      args.baseDir = argv[++i].replace(/^~(?=\/|$)/, NodeOS.homedir());
    } else if (a === "--port" && argv[i + 1]) args.port = Number(argv[++i]);
    else if (a === "--host" && argv[i + 1]) args.host = argv[++i];
    else if (a === "--remote" && argv[i + 1]) args.remote = argv[++i];
    else if (a === "--branch" && argv[i + 1]) args.branch = argv[++i];
    else if (a === "--force") args.force = true;
  }
  return args;
}

function run(cmd, args, opts = {}) {
  return NodeChildProcess.execFileSync(cmd, args, { cwd: REPO_DIR, encoding: "utf8", ...opts });
}

const opts = parseArgs(process.argv.slice(2));
const beforeSha = run("git", ["rev-parse", "HEAD"]).trim();
run("git", ["fetch", opts.remote, opts.branch], { stdio: "inherit" });
const remoteSha = run("git", ["rev-parse", `${opts.remote}/${opts.branch}`]).trim();

if (beforeSha === remoteSha && !opts.force) {
  console.log(`Already up to date at ${beforeSha.slice(0, 8)}.`);
  process.exit(0);
}

const changedFiles =
  beforeSha === remoteSha
    ? []
    : run("git", ["diff", "--name-only", `${beforeSha}..${remoteSha}`])
        .trim()
        .split("\n")
        .filter(Boolean);

console.log(
  `Updating ${beforeSha.slice(0, 8)} -> ${remoteSha.slice(0, 8)} (${changedFiles.length} file(s))...`,
);
run("git", ["pull", "--ff-only", opts.remote, opts.branch], { stdio: "inherit" });

if (changedFiles.some((f) => f === "pnpm-lock.yaml" || f.endsWith("package.json"))) {
  run("vp", ["install"], { stdio: "inherit" });
}
run("vp", ["run", "--filter", "t3", "build"], { stdio: "inherit" });

const runtimeJson = NodePath.join(opts.baseDir, "userdata", "server-runtime.json");
if (NodeFS.existsSync(runtimeJson)) {
  try {
    const meta = JSON.parse(NodeFS.readFileSync(runtimeJson, "utf8"));
    if (typeof meta.pid === "number" && meta.pid > 1) {
      try {
        process.kill(meta.pid, "SIGTERM");
      } catch {}
    }
  } catch {}
}

await new Promise((r) => setTimeout(r, 800));

NodeFS.mkdirSync(opts.baseDir, { recursive: true });
const logFd = NodeFS.openSync(NodePath.join(opts.baseDir, "server.log"), "w");
const child = NodeChildProcess.spawn(
  process.execPath,
  [
    NodePath.join(REPO_DIR, "apps", "server", "dist", "bin.mjs"),
    "serve",
    "--port",
    String(opts.port),
    "--host",
    opts.host,
    "--base-dir",
    opts.baseDir,
  ],
  {
    cwd: REPO_DIR,
    env: { ...process.env, T3CODE_NO_BROWSER: "1" },
    detached: true,
    stdio: ["ignore", logFd, logFd],
  },
);
child.unref();

const url = `http://${opts.host}:${opts.port}/`;
let ok = false;
for (let i = 0; i < 40; i++) {
  try {
    const res = await fetch(url);
    if (res.ok) {
      ok = true;
      break;
    }
  } catch {}
  await new Promise((r) => setTimeout(r, 250));
}

if (!ok) {
  console.error(
    `Server did not respond on ${url}; check ${NodePath.join(opts.baseDir, "server.log")}`,
  );
  process.exit(1);
}
console.log(
  `Updated to ${remoteSha.slice(0, 8)} and restarted cleanly (PID ${child.pid}) at ${url}`,
);
