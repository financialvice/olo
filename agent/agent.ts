import { mkdirSync } from "node:fs";
import path from "node:path";

import type { Subprocess } from "bun";
import { Schema } from "effect";

import { ToAgent } from "../src/wire.ts";
import type { FromAgent } from "../src/wire.ts";
import { install } from "./install.ts";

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
interface Launch {
  cmd: readonly string[];
  env: Readonly<Record<string, string>>;
  cwd: string;
}

const parse = Schema.decodeUnknownSync(Schema.fromJsonString(ToAgent));
const [url = "", token = "", root = "."] = Bun.argv.slice(2);
const cwd = path.resolve(root, "workspace");
const home = path.resolve(root, "sessions");
const BUFFER = 5000;
const PING_MS = 20_000;
const KEEP = ["USER", "LOGNAME", "SHELL", "LANG", "TMPDIR", "TERM"];
const bins = await install();
const base = {
  ...Object.fromEntries(KEEP.flatMap((k) => (process.env[k] === undefined ? [] : [[k, process.env[k]]]))),
  PATH: [...bins, process.env.PATH ?? ""].join(":"),
};
const procs = new Map<string, Proc>();
const served = new Map<string, Subprocess>();
const bridges = new Map<string, Bridge>();
let socket: WebSocket | undefined;
let backoff = 1000;

mkdirSync(cwd, { recursive: true });
mkdirSync(home, { recursive: true });

const send = (m: FromAgent) => {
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
    cwd,
    env: base,
    stdin: stdin === undefined ? "ignore" : new Blob([stdin]),
    stdout: "pipe",
  });
  const out = await new Response(p.stdout).text();
  send({ t: "reply", id, code: await p.exited, out });
};

const spawn = (id: string, l: Launch) => {
  const p = Bun.spawn([...l.cmd], {
    cwd: l.cwd,
    env: { ...base, ...l.env },
    stdin: "pipe",
    stdout: "pipe",
    stderr: "ignore",
  });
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

const serve = async (id: string, key: string, port: number, l: Launch) => {
  if (served.get(key)?.exitCode === null) return send({ t: "reply", id, code: 0, out: "alive" });
  const env = { ...base, ...l.env };
  const p = Bun.spawn([...l.cmd], { cwd: l.cwd, env, stdin: "ignore", stdout: "ignore", stderr: "ignore" });
  served.set(key, p);
  const ok = await ready(port, 200, p);
  return send({ t: "reply", id, code: ok ? 0 : 1, out: ok ? "started" : "not ready" });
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

const relay = (id: string, data: string) => {
  const b = bridges.get(id);
  if (b?.ws.readyState === WebSocket.OPEN) b.ws.send(data);
  else b?.queue.push(data);
};

const input = (id: string, data: string) => {
  const stdin = procs.get(id)?.p.stdin;
  void stdin?.write(data);
  void stdin?.flush();
};

const unbridge = (id: string) => {
  const b = bridges.get(id);
  bridges.delete(id);
  b?.ws.close();
};

const kill = (id: string) => {
  procs.get(id)?.p.kill();
  served.get(id)?.kill();
  served.delete(id);
};

const resume = (id: string, from: number) => {
  const proc = procs.get(id);
  if (!proc) return;
  for (const b of proc.buf) if (b.seq >= from) send({ t: "out", id, seq: b.seq, data: b.data });
  finish(id, proc);
};

const handle = async (m: ToAgent) => {
  if (m.t === "run") return await run(m.id, m.cmd, m.stdin);
  if (m.t === "serve") return await serve(m.id, m.key, m.port, m);
  if (m.t === "spawn") return spawn(m.id, m);
  if (m.t === "in") return input(m.id, m.data);
  if (m.t === "eof") return await procs.get(m.id)?.p.stdin.end();
  if (m.t === "kill") return kill(m.id);
  if (m.t === "resume") return resume(m.id, m.from);
  if (m.t === "open") return open(m.id, m.port, m.authorization);
  if (m.t === "msg") return relay(m.id, m.data);
  return unbridge(m.id);
};

const receive = async (raw: string) => {
  try {
    await handle(parse(raw));
  } catch (error) {
    console.error("bad frame", error);
  }
};

const shutdown = async () => {
  const all = [...[...procs.values()].map((p) => p.p), ...served.values()];
  for (const p of all) p.kill("SIGKILL");
  await Promise.all(all.map(async (p) => await p.exited));
  process.exit(0);
};

const connect = () => {
  const ws = new WebSocket(url, { headers: { authorization: `Bearer ${token}` } });
  ws.addEventListener("open", () => {
    socket = ws;
    backoff = 1000;
    send({ t: "hello", cwd, home, procs: [...procs].map(([id, p]) => ({ id, seq: p.seq })) });
    console.log(`connected ${root}`);
  });
  ws.addEventListener("message", (e) => {
    const raw = String(e.data);
    if (raw !== "pong") receive(raw).catch(console.error);
  });
  ws.addEventListener("close", (e) => {
    if (socket !== undefined && socket !== ws) return;
    socket = undefined;
    for (const id of bridges.keys()) unbridge(id);
    if (e.code === 4000 || e.code === 4001) {
      shutdown().catch(console.error);
      return;
    }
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
