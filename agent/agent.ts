import { mkdirSync } from "node:fs";
import path from "node:path";

import type { FileSink, Subprocess } from "bun";
import { Schema } from "effect";

import { ToAgent } from "../src/wire.ts";
import type { FromAgent } from "../src/wire.ts";
import { install } from "./install.ts";

interface Proc {
  p: Subprocess;
  stdin?: FileSink;
  lines: string[];
  base: number;
  bridge?: string;
  done: boolean;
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
const EXITED = 4002;
const PING_MS = 20_000;
const KEEP = ["USER", "LOGNAME", "SHELL", "LANG", "TMPDIR", "TERM"];
const bins = await install();
const base = {
  ...Object.fromEntries(KEEP.flatMap((k) => (process.env[k] === undefined ? [] : [[k, process.env[k]]]))),
  PATH: [...bins, process.env.PATH ?? ""].join(":"),
};
const procs = new Map<string, Proc>();
const bridges = new Map<string, Bridge>();
const attached = new Map<string, string>();
let socket: WebSocket | undefined;
let backoff = 1000;

mkdirSync(cwd, { recursive: true });
mkdirSync(home, { recursive: true });

const send = (m: FromAgent) => {
  if (socket?.readyState !== WebSocket.OPEN) return false;
  socket.send(JSON.stringify(m));
  return true;
};

const detach = (id: string) => {
  const proc = procs.get(attached.get(id) ?? "");
  attached.delete(id);
  if (proc?.bridge === id) delete proc.bridge;
};

const end = (key: string, proc: Proc) => {
  if (proc.bridge === undefined || !send({ t: "close", id: proc.bridge, code: EXITED })) return;
  detach(proc.bridge);
  if (procs.get(key) === proc) procs.delete(key);
};

const emit = (proc: Proc, data: string) => {
  proc.lines.push(data);
  if (proc.lines.length > BUFFER) {
    proc.lines.shift();
    proc.base += 1;
  }
  if (proc.bridge !== undefined) send({ t: "msg", id: proc.bridge, data });
};

const pump = async (key: string, proc: Proc, out: ReadableStream<Uint8Array>) => {
  let rest = "";
  for await (const chunk of out.pipeThrough(new TextDecoderStream())) {
    const parts = (rest + chunk).split("\n");
    rest = parts.pop() ?? "";
    for (const line of parts) if (line.trim()) emit(proc, line);
  }
  await proc.p.exited;
  proc.done = true;
  end(key, proc);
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

const ready = async (port: number, tries: number, p: Subprocess): Promise<boolean> => {
  if (p.exitCode !== null) return false;
  const ok = await fetch(`http://127.0.0.1:${port}/readyz`)
    .then((r) => r.ok)
    .catch(() => false);
  if (ok || tries <= 1) return ok;
  await Bun.sleep(50);
  return await ready(port, tries - 1, p);
};

const serve = async (id: string, key: string, l: Launch, port?: number) => {
  if (procs.get(key)?.p.exitCode === null) return send({ t: "reply", id, code: 0, out: "alive" });
  const env = { ...base, ...l.env };
  if (port === undefined) {
    const p = Bun.spawn([...l.cmd], { cwd: l.cwd, env, stdin: "pipe", stdout: "pipe", stderr: "ignore" });
    const proc: Proc = { p, stdin: p.stdin, lines: [], base: 0, done: false };
    procs.set(key, proc);
    void pump(key, proc, p.stdout);
    return send({ t: "reply", id, code: 0, out: "started" });
  }
  const p = Bun.spawn([...l.cmd], { cwd: l.cwd, env, stdin: "ignore", stdout: "ignore", stderr: "ignore" });
  procs.set(key, { p, lines: [], base: 0, done: false });
  const ok = await ready(port, 200, p);
  return send({ t: "reply", id, code: ok ? 0 : 1, out: ok ? "started" : "not ready" });
};

const attach = (id: string, key: string, from: number) => {
  const proc = procs.get(key);
  if (!proc) return send({ t: "close", id, code: EXITED });
  if (proc.bridge !== undefined) send({ t: "close", id: proc.bridge });
  if (proc.bridge !== undefined) detach(proc.bridge);
  proc.bridge = id;
  attached.set(id, key);
  for (const [i, data] of proc.lines.entries()) if (proc.base + i >= from) send({ t: "msg", id, data });
  if (proc.done) end(key, proc);
  return true;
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
  const key = attached.get(id);
  if (key !== undefined) {
    const stdin = procs.get(key)?.stdin;
    void stdin?.write(data);
    void stdin?.flush();
    return;
  }
  const b = bridges.get(id);
  if (b?.ws.readyState === WebSocket.OPEN) b.ws.send(data);
  else b?.queue.push(data);
};

const unbridge = (id: string) => {
  if (attached.has(id)) return detach(id);
  const b = bridges.get(id);
  bridges.delete(id);
  return b?.ws.close();
};

const kill = (key: string) => {
  procs.get(key)?.p.kill();
  procs.delete(key);
};

const handle = async (m: ToAgent) => {
  if (m.t === "run") return await run(m.id, m.cmd, m.stdin);
  if (m.t === "serve") return await serve(m.id, m.key, m, m.port);
  if (m.t === "kill") return kill(m.id);
  if (m.t === "open") return open(m.id, m.port, m.authorization);
  if (m.t === "attach") return attach(m.id, m.key, m.from);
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
  const all = [...procs.values()].map((p) => p.p);
  for (const p of all) p.kill("SIGKILL");
  await Promise.all(all.map(async (p) => await p.exited));
  process.exit(0);
};

const connect = () => {
  const ws = new WebSocket(url, { headers: { authorization: `Bearer ${token}` } });
  ws.addEventListener("open", () => {
    socket = ws;
    backoff = 1000;
    send({ t: "hello", cwd, home });
    console.log(`connected ${root}`);
  });
  ws.addEventListener("message", (e) => {
    const raw = String(e.data);
    if (raw !== "pong") receive(raw).catch(console.error);
  });
  ws.addEventListener("close", (e) => {
    if (socket !== undefined && socket !== ws) return;
    socket = undefined;
    for (const id of [...bridges.keys(), ...attached.keys()]) unbridge(id);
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
