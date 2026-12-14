import { Database } from "bun:sqlite";
import { mkdirSync } from "node:fs";
import { hostname } from "node:os";
import path from "node:path";

import type { Subprocess } from "bun";
import { Cause, Console, Deferred, Effect, Option, Schedule, Schema, Stream } from "effect";
import type { Scope } from "effect";
import { Socket } from "effect/socket";

import { EXITED, OVERSIZE, PING_MS, tooLarge, ToAgent, VERSION, Write } from "../src/wire.ts";
import type { FromAgent } from "../src/wire.ts";
import { cli } from "./cli.ts";
import { bins, install, missing } from "./install.ts";

interface Proc {
  p: Subprocess;
  write?: (d: string) => void;
  replay: Database;
  next: number;
  bridge?: string;
  done: boolean;
}

const parse = Schema.decodeUnknownOption(Schema.fromJsonString(ToAgent));
const frame = Schema.decodeUnknownSync(Schema.fromJsonString(Write));
const [url = "", root = "."] = Bun.argv.slice(2);
const token = process.env.OLO_PAIR ?? "";
delete process.env.OLO_PAIR;
const diagnostic = (event: string, fields: Record<string, string | number> = {}) =>
  Console.error(JSON.stringify({ event, t: Date.now(), protocol: VERSION, ...fields }));
const cwd = path.resolve(root, "work");
const home = path.resolve(root, "homes");
const MAX_FRAME = 32 * 1024 * 1024;
const KEEP = ["USER", "LOGNAME", "SHELL", "LANG", "TMPDIR", "TERM"];
const base = {
  ...Object.fromEntries(KEEP.flatMap((k) => (process.env[k] === undefined ? [] : [[k, process.env[k]]]))),
  HOME: path.join(home, ".shell"),
  PATH: [...bins, process.env.PATH ?? ""].join(":"),
};
const procs = new Map<string, Proc>();
let executing = 0;
const bridges = new Map<string, (data?: string) => void>();
let socket: WebSocket | undefined;

mkdirSync(cwd, { recursive: true });
mkdirSync(base.HOME, { recursive: true, mode: 0o700 });

const send = (m: FromAgent) => {
  if (socket?.readyState !== WebSocket.OPEN) return false;
  const packet = JSON.stringify(m);
  if (Buffer.byteLength(packet) <= MAX_FRAME) socket.send(packet);
  else if (m.t === "reply") socket.send(JSON.stringify({ t: "reply", id: m.id, code: -1, out: tooLarge }));
  else if (m.t === "msg") socket.send(JSON.stringify({ t: "close", id: m.id, code: OVERSIZE }));
  return true;
};

const disconnect = (proc: Proc, code?: number) => {
  const { bridge } = proc;
  if (bridge === undefined) return false;
  bridges.get(bridge)?.();
  return send({ t: "close", id: bridge, code });
};

const end = (key: string, proc: Proc) => {
  if (disconnect(proc, EXITED) && procs.get(key) === proc) procs.delete(key);
};

const openReplay = () => {
  const db = new Database();
  db.run(`
    PRAGMA temp_store = FILE;
    PRAGMA temp.cache_size = -128;
    PRAGMA temp.journal_mode = OFF;
    CREATE TEMP TABLE frames (seq INTEGER PRIMARY KEY, data TEXT);
    CREATE TEMP TABLE seen (id TEXT PRIMARY KEY);
    BEGIN;
  `);
  return db;
};

const emit = (proc: Proc, data: string) => {
  proc.replay.query("INSERT INTO frames VALUES (?, ?)").run(proc.next++, data);
  if (proc.bridge !== undefined) send({ t: "msg", id: proc.bridge, data });
};

const output = (stream: ReadableStream<Uint8Array>) =>
  Stream.fromReadableStream({
    evaluate: () => stream,
    onError: (cause) => new Error("Failed to read output", { cause }),
  });

const supervise = Effect.fn("Agent.supervise")(function* supervise(
  key: string,
  proc: Proc,
  out: ReadableStream<Uint8Array>,
  endpoint?: Deferred.Deferred<string, Error>
) {
  yield* Effect.addFinalizer(() => Effect.sync(() => proc.replay.close()));
  yield* output(out).pipe(
    Stream.decodeText(),
    Stream.splitLines,
    Stream.filter((line) => line.trim().length > 0),
    Stream.runForEach((line) => {
      if (!endpoint) return Effect.sync(() => emit(proc, line));
      const address = /ws:\/\/127\.0\.0\.1:\d+/u.exec(line)?.[0];
      return address === undefined ? Effect.void : Deferred.succeed(endpoint, address);
    }),
    Effect.ignore
  );
  if (endpoint) yield* Deferred.fail(endpoint, new Error("Codex exited before opening its WebSocket"));
  const code = yield* Effect.promise(async () => await proc.p.exited);
  if (code !== 0 && procs.get(key) === proc) yield* diagnostic("agent.exited", { thread: key, code });
  proc.done = true;
  end(key, proc);
  if (procs.get(key) === proc) {
    yield* Effect.sleep("10 minutes");
    if (procs.get(key) === proc) procs.delete(key);
  }
}, Effect.scoped);

const exec = Effect.fn("Agent.exec")(function* execute(cmd: string, stdin?: string, dir?: string) {
  const folder = path.resolve(cwd, dir ?? ".");
  mkdirSync(folder, { recursive: true });
  const p = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.spawn(["sh", "-c", `exec 2>&1\n${cmd}`], {
        cwd: folder,
        env: base,
        stdin: stdin === undefined ? "ignore" : new Blob([stdin]),
        stdout: "pipe",
      })
    ),
    (child) =>
      Effect.sync(() => {
        if (child.exitCode === null) child.kill("SIGKILL");
      })
  );
  let bytes = 0;
  const out = yield* output(p.stdout).pipe(
    Stream.filter((chunk) => {
      bytes += chunk.byteLength;
      return bytes <= MAX_FRAME;
    }),
    Stream.decodeText(),
    Stream.mkString
  );
  const code = yield* Effect.promise(async () => await p.exited);
  return bytes > MAX_FRAME ? { code: -1, out: tooLarge } : { code, out };
}, Effect.scoped);

const run = Effect.fn("Agent.run")(function* run(m: Extract<ToAgent, { t: "run" | "install" }>) {
  const job = m.t === "install" ? install(m.name).pipe(Effect.as({ code: 0, out: "" })) : exec(m.cmd, m.stdin, m.cwd);
  executing += 1;
  return yield* job.pipe(
    Effect.ensuring(
      Effect.sync(() => {
        executing -= 1;
      })
    )
  );
});

const dial = Effect.fn("Codex.connect")(function* dial(
  proc: Proc,
  endpoint: Deferred.Deferred<string, Error>,
  secret: string
) {
  const address = yield* Deferred.await(endpoint).pipe(Effect.timeout("10 seconds"));
  yield* Effect.callback<boolean, Error>((resume) => {
    const ws = new WebSocket(address, { headers: { authorization: `Bearer ${secret}` } });
    ws.addEventListener("open", () => resume(Effect.succeed(true)), { once: true });
    ws.addEventListener("message", (e) => emit(proc, String(e.data)));
    ws.addEventListener("close", () => {
      resume(Effect.fail(new Error("Codex disconnected")));
      proc.p.kill();
    });
    proc.write = (d) => ws.send(d);
    return Effect.sync(() => ws.terminate());
  }).pipe(Effect.timeout("10 seconds"));
});

const serve = Effect.fn("Agent.serve")(function* serve(scope: Scope.Scope, l: Extract<ToAgent, { t: "serve" }>) {
  const { key } = l;
  if (procs.get(key)?.p.exitCode === null) return { code: 0, out: "alive" };
  mkdirSync(l.cwd, { recursive: true });
  mkdirSync(l.env.HOME, { recursive: true, mode: 0o700 });
  if (l.env.CODEX_HOME !== undefined) mkdirSync(l.env.CODEX_HOME, { recursive: true, mode: 0o700 });
  const env = { ...base, ...l.env };
  const track = (p: Subprocess, write?: (d: string) => void) => {
    const proc = { p, write, replay: openReplay(), next: 0, done: false };
    procs.set(key, proc);
    return proc;
  };
  if (l.cmd[0] !== "codex") {
    const p = Bun.spawn([...l.cmd], { cwd: l.cwd, env, stdin: "pipe", stdout: "pipe", stderr: "ignore" });
    const write = (d: string) => {
      void p.stdin.write(d);
      void p.stdin.flush();
    };
    const proc = track(p, write);
    yield* supervise(key, proc, p.stdout).pipe(Effect.forkIn(scope));
    return { code: 0, out: "started" };
  }
  const secret = crypto.randomUUID();
  const hash = new Bun.CryptoHasher("sha256").update(secret).digest("hex");
  const cmd = [...l.cmd, "--listen", "ws://127.0.0.1:0", "--ws-auth", "capability-token", "--ws-token-sha256", hash];
  const p = Bun.spawn(cmd, { cwd: l.cwd, env, stdin: "ignore", stdout: "ignore", stderr: "pipe" });
  const proc = track(p);
  const endpoint = yield* Deferred.make<string, Error>();
  yield* supervise(key, proc, p.stderr, endpoint).pipe(Effect.forkIn(scope));
  yield* dial(proc, endpoint, secret).pipe(Effect.onError(() => Effect.sync(() => p.kill())));
  return { code: 0, out: "started" };
});

const attach = (id: string, key: string, from: number) => {
  const proc = procs.get(key);
  if (!proc) return send({ t: "close", id, code: EXITED });
  disconnect(proc);
  proc.bridge = id;
  bridges.set(id, (data) => {
    if (data === undefined) {
      bridges.delete(id);
      delete proc.bridge;
      return;
    }
    const { k, d } = frame(data);
    if (k !== undefined && !proc.replay.query("INSERT OR IGNORE INTO seen VALUES (?)").run(k).changes) return;
    proc.write?.(d);
  });
  const frames = proc.replay.query<{ data: string }, [number]>("SELECT data FROM frames WHERE seq >= ? ORDER BY seq");
  for (const { data } of frames.iterate(from)) send({ t: "msg", id, data });
  send({ t: "msg", id, data: "" });
  if (proc.done) end(key, proc);
  return true;
};

const kill = (key: string) => {
  const proc = procs.get(key);
  if (!proc) return;
  disconnect(proc, EXITED);
  procs.delete(key);
  proc.p.kill();
};

const receive = Effect.fnUntraced(function* receive(scope: Scope.Scope, raw: string) {
  const msg = parse(raw);
  if (Option.isNone(msg)) return;
  const m = msg.value;
  const { id } = m;
  if (m.t === "msg" || m.t === "close") bridges.get(id)?.(m.t === "msg" ? m.data : undefined);
  else if (m.t === "kill") kill(id);
  else if (m.t === "attach") attach(id, m.key, m.from);
  else if (m.t === "trim") procs.get(id)?.replay.query("DELETE FROM frames WHERE seq < ?").run(m.upTo);
  else if (m.t === "cli") yield* cli(m, base, bridges, send).pipe(Effect.forkIn(scope, { startImmediately: true }));
  else {
    const work = m.t === "serve" ? serve(scope, m) : run(m);
    yield* work.pipe(
      Effect.matchCause({
        onFailure: (cause) => send({ t: "reply", id, code: 1, out: Cause.pretty(cause) }),
        onSuccess: (reply) => send({ t: "reply", id, ...reply }),
      }),
      Effect.forkIn(scope, { startImmediately: true })
    );
  }
});

const connect = Effect.fn("Agent.connect")(function* connect(scope: Scope.Scope) {
  const ws = yield* Effect.acquireRelease(
    Effect.sync(() => new WebSocket(url, { headers: { authorization: `Bearer ${token}` } })),
    (client) =>
      Effect.sync(() => {
        socket = undefined;
        for (const stop of bridges.values()) stop();
        client.terminate();
      })
  );
  const transport = yield* Socket.fromWebSocket(Effect.succeed(ws), { openTimeout: "30 seconds" });
  const pull = yield* Socket.readerString(transport);
  socket = ws;
  send({
    t: "hello",
    cwd,
    home,
    hostname: hostname(),
    platform: process.platform,
    arch: process.arch,
    v: VERSION,
    missing: missing(),
  });
  yield* Console.log(`connected ${root}`);
  yield* Effect.addFinalizer(() => Console.log("disconnected"));
  let heard = Date.now();
  const heartbeat = Effect.sync(() => {
    if (Date.now() - heard > PING_MS * 3) ws.terminate();
    else ws.send("ping");
  });
  yield* heartbeat.pipe(Effect.repeat(Schedule.spaced(PING_MS)), Effect.forkScoped);
  const read = Effect.gen(function* readFrames() {
    const frames = yield* pull;
    heard = Date.now();
    for (const raw of frames) if (raw !== "pong") yield* receive(scope, raw);
  });
  const { reason } = yield* read.pipe(Effect.forever, Effect.flip);
  if (reason._tag === "SocketCloseError") {
    if (reason.code === 4000) return 75;
    if (reason.code === 4001) return 0;
  }
  yield* diagnostic(
    "host.reconnecting",
    reason._tag === "SocketCloseError" ? { code: reason.code } : { error: reason._tag }
  );
  yield* Effect.sleep("1 second");
  return -1;
}, Effect.scoped);

const update = Effect.gen(function* updateAgent() {
  if (!token) return yield* Effect.never;
  const bytes = yield* Effect.promise(async () => await Bun.file(Bun.main).arrayBuffer());
  const hash = new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
  const endpoint = new URL("/agent.js", url.replace(/^ws/u, "http"));
  const check = Effect.tryPromise(async (signal) => {
    if (procs.size + bridges.size > 0 || !socket) return false;
    const r = await fetch(endpoint, {
      headers: { authorization: `Bearer ${token}`, "if-none-match": `"${hash}"` },
      signal,
      redirect: "error",
    });
    await r.body?.cancel();
    return r.ok && r.headers.has("etag") && procs.size + bridges.size === 0 && executing === 0;
  }).pipe(
    Effect.timeout("15 seconds"),
    Effect.tapError(() => diagnostic("host.update_check_failed")),
    Effect.orElseSucceed(() => false),
    Effect.delay("5 minutes")
  );
  yield* check.pipe(Effect.repeat({ until: (available) => available }));
  return 75;
});

const stop = Effect.callback<number>((resume) => {
  const done = () => resume(Effect.succeed(0));
  process.on("SIGTERM", done);
  process.on("SIGINT", done);
  return Effect.sync(() => {
    process.off("SIGTERM", done);
    process.off("SIGINT", done);
  });
});
const parent = Number(process.env.OLO_PARENT);
const orphan =
  parent > 0
    ? Effect.try(() => process.kill(parent, 0)).pipe(
        Effect.repeat(Schedule.spaced("1 second")),
        Effect.ignore,
        Effect.as(0)
      )
    : Effect.never;
const program = Effect.gen(function* main() {
  const scope = yield* Effect.scope;
  yield* Effect.addFinalizer(() =>
    Effect.forEach(
      procs.values(),
      (proc) =>
        Effect.promise(async () => {
          proc.p.kill("SIGKILL");
          await proc.p.exited;
        }),
      { discard: true, concurrency: "unbounded" }
    )
  );
  const session = connect(scope).pipe(
    Effect.tapError(({ _tag }) => diagnostic("host.connect_failed", { error: _tag })),
    Effect.retry(Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("10 seconds")])),
    Effect.repeat({ while: (code) => code === -1 })
  );
  return yield* Effect.raceAllFirst([session, stop, orphan, update]);
});
process.exit(await Effect.runPromise(Effect.scoped(program)));
