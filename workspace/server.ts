import { mkdirSync } from "node:fs";
import path from "node:path";

import type { Subprocess } from "bun";
import { Schema } from "effect";

import versions from "../image/harnesses.json" with { type: "json" };

const Env = Schema.Record(Schema.String, Schema.String);
const Frame = Schema.Union([
  Schema.Struct({
    t: Schema.Literal("spawn"),
    id: Schema.String,
    cmd: Schema.Array(Schema.String),
    env: Env,
    cwd: Schema.String,
  }),
  Schema.Struct({
    t: Schema.Literal("serve"),
    id: Schema.String,
    key: Schema.String,
    port: Schema.Number,
    cmd: Schema.Array(Schema.String),
    env: Env,
    cwd: Schema.String,
  }),
  Schema.Struct({ t: Schema.Literal("in"), id: Schema.String, data: Schema.String }),
  Schema.Struct({ t: Schema.Literal("eof"), id: Schema.String }),
  Schema.Struct({ t: Schema.Literal("kill"), id: Schema.String }),
  Schema.Struct({ t: Schema.Literal("resume"), id: Schema.String, from: Schema.Number }),
  Schema.Struct({
    t: Schema.Literal("run"),
    id: Schema.String,
    cmd: Schema.String,
    stdin: Schema.optional(Schema.String),
  }),
  Schema.Struct({ t: Schema.Literal("open"), id: Schema.String, port: Schema.Number, authorization: Schema.String }),
  Schema.Struct({ t: Schema.Literal("msg"), id: Schema.String, data: Schema.String }),
  Schema.Struct({ t: Schema.Literal("close"), id: Schema.String }),
]);
const parse = Schema.decodeUnknownSync(Schema.fromJsonString(Frame));

type Json = string | number | boolean | undefined | readonly Json[] | { readonly [key: string]: Json };

interface Proc {
  p: Subprocess<"pipe", "pipe", "ignore">;
  seq: number;
  buf: { seq: number; data: string }[];
  code?: number;
}
interface Bridge {
  ws: WebSocket;
  queue: string[];
}

const [connectUrl = "", token = "", rootDir = "."] = Bun.argv.slice(2);
const root = path.resolve(rootDir);
const BUFFER = 5000;
const PING_MS = 20_000;
const KEEP = ["USER", "LOGNAME", "SHELL", "LANG", "TMPDIR", "TERM"];
const home = process.env.HOME ?? "";
const mac = process.platform === "darwin";
const arm = process.arch === "arm64";
const cache = mac ? `${home}/Library/Caches/olo` : `${process.env.XDG_CACHE_HOME ?? `${home}/.cache`}/olo`;
const triple = `${arm ? "aarch64" : "x86_64"}-${mac ? "apple-darwin" : "unknown-linux-musl"}`;
const platform = `${mac ? "darwin" : "linux"}-${arm ? "arm64" : "x64"}`;
const Manifest = Schema.Struct({ platforms: Schema.Record(Schema.String, Schema.Struct({ checksum: Schema.String })) });
const manifest = Schema.decodeUnknownSync(Manifest);

const sh = async (cmd: string) => {
  const p = Bun.spawn(["sh", "-c", `set -e\n${cmd}`], { stdout: "inherit", stderr: "inherit" });
  if ((await p.exited) !== 0) throw new Error(`install failed: ${cmd}`);
};

const install = async (name: "claude" | "codex", steps: (tmp: string) => string | Promise<string>) => {
  const dir = `${cache}/${name}/${versions[name]}`;
  if (await Bun.file(`${dir}/${name}`).exists()) return dir;
  const tmp = `${dir}.${process.pid}`;
  await sh(`rm -rf '${tmp}' && mkdir -p '${tmp}'\n${await steps(tmp)}\nmv '${tmp}' '${dir}'`);
  return dir;
};

const claudeDir = await install("claude", async (tmp) => {
  const url = `https://downloads.claude.ai/claude-code-releases/${versions.claude}`;
  const r = await fetch(`${url}/manifest.json`);
  const sum = manifest(await r.json()).platforms[platform]?.checksum ?? "";
  return `curl -fsSL ${url}/${platform}/claude -o '${tmp}/claude'\necho '${sum}  ${tmp}/claude' | shasum -a 256 -c\nchmod +x '${tmp}/claude'`;
});
const codexDir = await install("codex", (tmp) => {
  const url = `https://github.com/openai/codex/releases/download/rust-v${versions.codex}`;
  const get = (b: string) =>
    `curl -fsSL ${url}/${b}-${triple}.tar.gz | tar -xz -C '${tmp}'\nmv '${tmp}/${b}-${triple}' '${tmp}/${b}'`;
  return [get("codex"), get("codex-code-mode-host")].join("\n");
});
const baseEnv = {
  ...Object.fromEntries(KEEP.flatMap((k) => (process.env[k] === undefined ? [] : [[k, process.env[k]]]))),
  PATH: `${claudeDir}:${codexDir}:${process.env.PATH ?? ""}`,
};
const procs = new Map<string, Proc>();
const served = new Map<string, Subprocess>();
const bridges = new Map<string, Bridge>();
let socket: WebSocket | undefined;
let backoff = 1000;

mkdirSync(`${root}/workspace`, { recursive: true });
mkdirSync(`${root}/sessions`, { recursive: true });

const send = (m: Json) => {
  if (socket?.readyState !== WebSocket.OPEN) return false;
  socket.send(JSON.stringify(m));
  return true;
};

const finish = (id: string, proc: Proc) => {
  if (proc.code !== undefined && send({ t: "exit", id, code: proc.code })) procs.delete(id);
};

const pump = async (id: string, proc: Proc) => {
  const dec = new TextDecoder();
  for await (const chunk of proc.p.stdout) {
    const data = dec.decode(chunk, { stream: true });
    proc.seq += 1;
    proc.buf.push({ seq: proc.seq, data });
    if (proc.buf.length > BUFFER) proc.buf.shift();
    send({ t: "out", id, seq: proc.seq, data });
  }
  proc.code = await proc.p.exited;
  finish(id, proc);
};

const run = async (id: string, cmd: string, stdin?: string) => {
  const p = Bun.spawn(["sh", "-c", `exec 2>&1\n${cmd}`], {
    cwd: `${root}/workspace`,
    env: baseEnv,
    stdin: stdin === undefined ? "ignore" : new Blob([stdin]),
    stdout: "pipe",
  });
  const out = await new Response(p.stdout).text();
  send({ t: "ran", id, code: await p.exited, out });
};

const spawn = (id: string, cmd: readonly string[], env: Record<string, string>, cwd: string) => {
  const p = Bun.spawn([...cmd], { cwd, env: { ...baseEnv, ...env }, stdin: "pipe", stdout: "pipe", stderr: "ignore" });
  const proc: Proc = { p, seq: 0, buf: [] };
  procs.set(id, proc);
  void pump(id, proc);
};

const ready = async (port: number, tries: number, p: Subprocess): Promise<boolean> => {
  if (p.exitCode !== null) return false;
  const ok = await fetch(`http://127.0.0.1:${port}/readyz`)
    .then((r) => r.ok)
    .catch(() => false);
  if (ok || tries <= 1) return ok;
  await Bun.sleep(50);
  return await ready(port, tries - 1, p);
};

const serve = async (
  id: string,
  m: { key: string; port: number; cmd: readonly string[]; env: Record<string, string>; cwd: string }
) => {
  if (served.get(m.key)?.exitCode === null) return send({ t: "ran", id, code: 0, out: "alive" });
  const env = { ...baseEnv, ...m.env };
  const p = Bun.spawn([...m.cmd], { cwd: m.cwd, env, stdin: "ignore", stdout: "ignore", stderr: "ignore" });
  served.set(m.key, p);
  const ok = await ready(m.port, 200, p);
  return send({ t: "ran", id, code: ok ? 0 : 1, out: ok ? "started" : "not ready" });
};

const open = (id: string, port: number, authorization: string) => {
  const ws = new WebSocket(`ws://127.0.0.1:${port}`, { headers: { authorization } });
  const b: Bridge = { ws, queue: [] };
  bridges.set(id, b);
  ws.addEventListener("open", () => {
    for (const d of b.queue.splice(0)) ws.send(d);
  });
  ws.addEventListener("message", (e) => {
    send({ t: "msg", id, data: String(e.data) });
  });
  ws.addEventListener("close", () => {
    if (bridges.delete(id)) send({ t: "close", id });
  });
};

const kill = (id: string) => {
  procs.get(id)?.p.kill();
  served.get(id)?.kill();
  served.delete(id);
};

const relay = (id: string, data: string) => {
  const b = bridges.get(id);
  if (b?.ws.readyState === WebSocket.OPEN) b.ws.send(data);
  else b?.queue.push(data);
};

const closeBridges = () => {
  const all = [...bridges.values()];
  bridges.clear();
  for (const b of all) b.ws.close();
};

const handle = (raw: string) => {
  const m = parse(raw);
  const proc = procs.get(m.id);
  switch (m.t) {
    case "run": {
      void run(m.id, m.cmd, m.stdin);
      break;
    }
    case "spawn": {
      spawn(m.id, m.cmd, m.env, m.cwd);
      break;
    }
    case "serve": {
      void serve(m.id, m);
      break;
    }
    case "in": {
      void proc?.p.stdin.write(m.data);
      void proc?.p.stdin.flush();
      break;
    }
    case "eof": {
      void proc?.p.stdin.end();
      break;
    }
    case "kill": {
      kill(m.id);
      break;
    }
    case "resume": {
      if (!proc) break;
      for (const b of proc.buf) if (b.seq >= m.from) send({ t: "out", id: m.id, seq: b.seq, data: b.data });
      finish(m.id, proc);
      break;
    }
    case "open": {
      open(m.id, m.port, m.authorization);
      break;
    }
    case "msg": {
      relay(m.id, m.data);
      break;
    }
    case "close": {
      const b = bridges.get(m.id);
      bridges.delete(m.id);
      b?.ws.close();
      break;
    }
    default:
  }
};

const shutdown = async () => {
  const all = [...[...procs.values()].map((p) => p.p), ...served.values()];
  for (const p of all) p.kill("SIGKILL");
  await Promise.all(all.map(async (p) => await p.exited));
  process.exit(0);
};

const connect = () => {
  const ws = new WebSocket(connectUrl, { headers: { authorization: `Bearer ${token}` } });
  ws.addEventListener("open", () => {
    socket = ws;
    backoff = 1000;
    send({ t: "hello", root, procs: [...procs].map(([id, p]) => ({ id, seq: p.seq })) });
    console.log(`connected ${root}`);
  });
  ws.addEventListener("message", (e) => {
    const raw = String(e.data);
    if (raw === "pong") return;
    try {
      handle(raw);
    } catch (error) {
      console.error("bad frame", error);
    }
  });
  ws.addEventListener("close", (e) => {
    socket = undefined;
    closeBridges();
    if (e.code === 4000 || e.code === 4001) shutdown().catch(console.error);
    console.log(`disconnected ${e.code}, retrying in ${backoff}ms`);
    setTimeout(connect, backoff);
    backoff = Math.min(backoff * 2, 10_000);
  });
};

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => {
    shutdown().catch(console.error);
  });
}
setInterval(() => socket?.send("ping"), PING_MS);
connect();
