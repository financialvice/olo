import { DurableObject } from "cloudflare:workers";
import { Option, Schema } from "effect";

import { Agent, AgentPatch, Decision, Msg, harnesses, retry } from "./harness.ts";
import type { AnyHarness, Event, Hook, HookCall, HookOn, Io, Spec, Wire } from "./harness.ts";

const Strings = Schema.Record(Schema.String, Schema.String);
const Cred = Schema.Struct({
  env: Schema.optional(Strings),
  files: Schema.optional(Strings),
  refresh: Schema.optional(Schema.Literal("codex")),
});
type Cred = typeof Cred.Type;
const NewSession = Schema.Struct({
  workspace: Schema.optional(Schema.String),
  agent: Agent,
  account: Schema.String,
  input: Schema.optional(Schema.String),
});
type NewSession = typeof NewSession.Type;
const Kind = Schema.Literals(["container", "remote"]);
type Kind = typeof Kind.Type;
type Patch = typeof AgentPatch.Type;
const decode = <S extends Schema.Codec<unknown, unknown>>(s: S) =>
  Schema.decodeUnknownSync(Schema.fromJsonString(s), { onExcessProperty: "error" });
const body = {
  cred: decode(Cred),
  workspace: decode(Schema.Struct({ from: Schema.optional(Schema.String), kind: Schema.optional(Kind) })),
  exec: decode(Schema.Struct({ cmd: Schema.String })),
  session: decode(NewSession),
  message: decode(Msg),
  patch: decode(AgentPatch),
  restart: decode(Schema.Struct({ account: Schema.optional(Schema.String) })),
};
const decision = Schema.decodeUnknownSync(Schema.fromJsonString(Decision));
const Json = Schema.fromJsonString(Schema.Json);
const parseLine = Schema.decodeUnknownOption(Json);
const parseStored = Schema.decodeUnknownSync(Json);
const Frame = Schema.Union([
  Schema.Struct({
    t: Schema.Literal("hello"),
    root: Schema.String,
    procs: Schema.Array(Schema.Struct({ id: Schema.String, seq: Schema.Number })),
  }),
  Schema.Struct({ t: Schema.Literal("out"), id: Schema.String, seq: Schema.Number, data: Schema.String }),
  Schema.Struct({ t: Schema.Literal("exit"), id: Schema.String, code: Schema.Number }),
  Schema.Struct({ t: Schema.Literal("ran"), id: Schema.String, code: Schema.Number, out: Schema.String }),
  Schema.Struct({ t: Schema.Literal("msg"), id: Schema.String, data: Schema.String }),
  Schema.Struct({ t: Schema.Literal("close"), id: Schema.String }),
]);
const parseFrame = Schema.decodeUnknownSync(Schema.fromJsonString(Frame));
const CodexAuth = Schema.Struct({
  tokens: Schema.Struct({
    access_token: Schema.String,
    refresh_token: Schema.String,
    id_token: Schema.optional(Schema.String),
    account_id: Schema.optional(Schema.NullOr(Schema.String)),
  }),
});
const codexAuth = Schema.decodeUnknownSync(Schema.fromJsonString(CodexAuth));
const jsonObject = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Record(Schema.String, Schema.Json)));
const jwt = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Struct({ exp: Schema.Number })));
const freshTokens = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      access_token: Schema.optionalKey(Schema.String),
      id_token: Schema.optionalKey(Schema.String),
      refresh_token: Schema.optionalKey(Schema.String),
    })
  )
);

type Snapshot = Awaited<ReturnType<Container["snapshotContainer"]>>;
type Notice = "disconnected" | "reconnected" | "lost";
interface Spawn {
  env: Record<string, string>;
  cwd: string;
}
interface Proc {
  out: WritableStreamDefaultWriter<Uint8Array>;
  seq: number;
}
interface Ran {
  code: number;
  out: string;
}
interface Conn {
  write: (data: string) => void | Promise<void>;
  close: () => void | Promise<void>;
}
interface Payload extends HookCall {
  session: string;
  on: HookOn;
  native: Schema.Json;
}
interface Config {
  id: string;
  workspace: string;
  agent: Agent;
  account: string;
  status: "active" | "ended";
  origin: string;
  secret: string;
}

const WORKSPACE_IDLE_MS = 5 * 60_000;
const SESSION_IDLE_MS = 10 * 60_000;
const OFFLINE_MS = 60_000;
const DAY_MS = 24 * 3_600_000;
const CODEX_AUTH = ".codex/auth.json";
const CONTAINER = { home: "/olo/sessions", cwd: "/workspace", host: "0.0.0.0" };
const OFFLINE = "remote workspace is offline";
const LOST = `workspace offline for more than ${OFFLINE_MS / 1000}s`;
const BUSY = `awk '/^State:/{s=$2} /^PPid:/{if(($2==0||$2==1)&&s!="Z")n++} END{print n}' /proc/[0-9]*/status`;
const DAEMON = `mkdir -p /olo/run && setsid -f sh -c 'echo $$ > "$0"; exec "$@"' "$0" "$@" > "$0.log" 2>&1 < /dev/null`;
const enc = new TextEncoder();
const json = (data: Parameters<typeof Response.json>[0], status = 200) => Response.json(data, { status });
const quote = (s: string) => `'${s.replaceAll("'", String.raw`'\''`)}'`;
const write = (path: string) => `mkdir -p "$(dirname ${quote(path)})" && cat > ${quote(path)}`;
const sha256 = async (s: string) => new Uint8Array(await crypto.subtle.digest("SHA-256", enc.encode(s))).toHex();
const pidfile = (key: string) => `/olo/run/${key}.pid`;
const own = (key: string) =>
  `p=$(cat ${pidfile(key)} 2>/dev/null) && tr '\\0' '\\n' < /proc/$p/environ | grep -qx OLO_SERVE=${key}`;

const lines = async function* lines(s: ReadableStream) {
  let buf = "";
  for await (const chunk of s.pipeThrough(new TextDecoderStream())) {
    buf += chunk;
    let i = buf.indexOf("\n");
    while (i >= 0) {
      const l = buf.slice(0, i);
      buf = buf.slice(i + 1);
      if (l.trim()) yield l;
      i = buf.indexOf("\n");
    }
  }
};

const webhook = async (hook: Hook, payload: Payload) => {
  try {
    const r = await fetch(hook.url, {
      method: "POST",
      headers: { "content-type": "application/json", ...hook.headers },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(((hook.timeout ?? 30) - 1) * 1000),
    });
    if (!r.ok) throw new Error(`webhook: ${r.status}`);
    const text = await r.text();
    return { decision: text.trim() ? decision(text) : {}, error: null };
  } catch (error) {
    return { decision: {}, error: String(error) };
  }
};

const createWorkspace = async (ctx: ExecutionContext, from?: string, kind: Kind = "container") => {
  const id = crypto.randomUUID();
  const snapshot = from === undefined ? undefined : await ctx.exports.Workspace.getByName(from).snapshot();
  return await ctx.exports.Workspace.getByName(id).init(id, snapshot, kind);
};

const workspaces = async (req: Request, ctx: ExecutionContext, id: string | undefined, sub: string, path: string) => {
  if (id === undefined) {
    const b = body.workspace(await req.text());
    return json(await createWorkspace(ctx, b.from, b.kind), 201);
  }
  const w = ctx.exports.Workspace.getByName(id);
  if (!sub) return json(req.method === "DELETE" ? await w.destroy() : await w.info());
  if (sub === "pause") return json(await w.pause());
  if (sub === "exec") return json(await w.run(body.exec(await req.text()).cmd));
  if (sub === "files" && req.method === "PUT") return json(await w.run(write(path), await req.text()));
  if (sub !== "files") return json({ error: "not found" }, 404);
  const r = await w.run(`cat ${quote(path)}`);
  return r.code ? json({ error: r.out }, 404) : new Response(r.out);
};

const sessions = async (req: Request, ctx: ExecutionContext, id: string | undefined, sub: string, url: URL) => {
  if (id === undefined) {
    const b = body.session(await req.text());
    const sid = crypto.randomUUID();
    const created = b.workspace === undefined ? await createWorkspace(ctx) : undefined;
    const workspace = b.workspace ?? created?.id ?? "";
    return json(await ctx.exports.Session.getByName(sid).create(sid, { ...b, workspace, origin: url.origin }), 201);
  }
  const s = ctx.exports.Session.getByName(id);
  const q = url.searchParams;
  const route = `${req.method} ${sub}`;
  if (route === "GET ") return json(await s.info());
  if (route === "PATCH ") return json(await s.update(body.patch(await req.text())));
  if (route === "DELETE ") return json(await s.end());
  if (route === "GET events") {
    const wait = Math.min(Number(q.get("wait") ?? 0), 55) * 1000;
    return json(await s.events(Number(q.get("after") ?? 0), q.get("types")?.split(",") ?? [], wait));
  }
  if (route === "POST messages") return json(await s.message(body.message(await req.text())), 202);
  if (route === "POST interrupt") return json(await s.interrupt());
  if (route === "POST close") return json(await s.close());
  if (route === "POST restart") return json(await s.restart(body.restart((await req.text()) || "{}").account));
  return json({ error: "not found" }, 404);
};

const route = async (req: Request, env: Env, ctx: ExecutionContext) => {
  const url = new URL(req.url);
  const [root, id, sub = "", ...rest] = url.pathname.split("/").filter(Boolean);
  if (root === "workspaces" && id !== undefined && sub === "connect") {
    return await ctx.exports.Workspace.getByName(id).fetch(req);
  }
  if (root === "sessions" && id !== undefined && sub === "hook" && req.method === "POST") {
    const q = url.searchParams;
    const out = await ctx.exports.Session.getByName(id).hook(Number(q.get("h")), q.get("t") ?? "", await req.text());
    return new Response(out, { headers: { "content-type": "application/json" } });
  }
  if (req.headers.get("authorization") !== `Bearer ${env.OLO_TOKEN}`) return json({ error: "unauthorized" }, 401);
  if (root === "accounts" && id !== undefined) {
    const a = ctx.exports.Account.getByName(id);
    return json(req.method === "PUT" ? await a.put(body.cred(await req.text())) : await a.info());
  }
  if (root === "workspaces") return await workspaces(req, ctx, id, sub, `/${rest.join("/")}`);
  if (root === "sessions") return await sessions(req, ctx, id, sub, url);
  return json({ error: "not found" }, 404);
};

export default {
  async fetch(req: Request, env: Env, ctx: ExecutionContext) {
    try {
      return await route(req, env, ctx);
    } catch (error) {
      return json({ error: String(error) }, Schema.isSchemaError(error) ? 400 : 500);
    }
  },
};

export class Account extends DurableObject<Env> {
  kv = this.ctx.storage.kv;

  put(a: Cred) {
    this.kv.put("account", a);
    return this.info();
  }

  info() {
    const a = this.kv.get<Cred>("account");
    if (!a) return { error: "no account" };
    return { env: Object.keys(a.env ?? {}), files: Object.keys(a.files ?? {}), refresh: a.refresh ?? null };
  }

  async credential() {
    const a = this.kv.get<Cred>("account");
    if (!a) throw new Error("no account");
    return a.refresh === "codex" ? await this.codex(a) : a;
  }

  async codex(a: Cred) {
    const text = a.files?.[CODEX_AUTH] ?? "";
    const raw = jsonObject(text);
    let { tokens } = codexAuth(text);
    const payload = tokens.access_token.split(".")[1] ?? "";
    const exp = jwt(atob(payload.replaceAll("-", "+").replaceAll("_", "/"))).exp * 1000;
    if (exp - Date.now() < DAY_MS) {
      const r = await fetch("https://auth.openai.com/oauth/token", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          grant_type: "refresh_token",
          client_id: "app_EMoamEEZ73f0CkXaXp7hrann",
          refresh_token: tokens.refresh_token,
        }),
      });
      if (!r.ok) throw new Error(`codex refresh: ${r.status}`);
      tokens = { ...tokens, ...freshTokens(await r.text()) };
      const auth = JSON.stringify({ ...raw, tokens, last_refresh: new Date().toISOString() });
      this.kv.put("account", { ...a, files: { ...a.files, [CODEX_AUTH]: auth } });
    }
    const auth = JSON.stringify({ ...raw, tokens: { ...tokens, refresh_token: "" } });
    return { ...a, files: { ...a.files, [CODEX_AUTH]: auth } };
  }
}

export class Workspace extends DurableObject<Env> {
  kv = this.ctx.storage.kv;
  snapping: Promise<Snapshot> | undefined;
  procs = new Map<string, Proc>();
  runs = new Map<string, (r: Ran) => void>();
  bridges = new Map<string, WebSocket>();
  offline: ReturnType<typeof setTimeout> | undefined;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    const c = ctx.container;
    if (c?.running === true) {
      void ctx.blockConcurrencyWhile(async () => await c.setInactivityTimeout(WORKSPACE_IDLE_MS * 2));
    }
  }

  get remote() {
    return this.kv.get<Kind>("kind") === "remote";
  }

  get socket() {
    return this.ctx.getWebSockets().find((w) => w.readyState === WebSocket.OPEN);
  }

  get sessions() {
    return this.kv.get<string[]>("sessions") ?? [];
  }

  get box() {
    const c = this.ctx.container;
    if (!c) throw new Error("workspace has no container");
    return c;
  }

  async init(id: string, snapshot: Snapshot | undefined, kind: Kind) {
    this.kv.put("id", id);
    this.kv.put("kind", kind);
    if (snapshot) this.kv.put("snapshot", snapshot);
    if (kind === "container") return { id, kind, from: snapshot?.id ?? null, token: null };
    const token = `${crypto.randomUUID()}${crypto.randomUUID()}`.replaceAll("-", "");
    this.kv.put("token", await sha256(token));
    return { id, kind, from: null, token };
  }

  info() {
    const base = { id: this.kv.get<string>("id") ?? null, kind: this.kv.get<Kind>("kind") ?? "container" };
    if (this.remote) {
      return { ...base, running: this.socket !== undefined, paused: false, root: this.kv.get<string>("root") ?? null };
    }
    const { running } = this.box;
    const paused = !running && this.kv.get("snapshot") !== undefined;
    return { ...base, running, paused, version: this.env.VERSION.id };
  }

  async up(session?: string) {
    if (this.remote) {
      if (session !== undefined) this.kv.put("sessions", [...new Set([...this.sessions, session])]);
      await retry(
        () => {
          if (this.socket === undefined) throw new Error(LOST);
        },
        OFFLINE_MS / 100,
        100
      );
      const root = this.kv.get<string>("root") ?? "";
      return { home: `${root}/sessions`, cwd: `${root}/workspace`, host: "127.0.0.1" };
    }
    const c = this.box;
    this.kv.put("active", Date.now());
    if (c.running) return CONTAINER;
    const snapshot = this.kv.get<Snapshot>("snapshot");
    const from = snapshot ? { containerSnapshot: snapshot } : { image: c.images.base };
    c.start({ ...from, instance: "standard-2", enableInternet: true, labels: { exp: "olo" } });
    await c.setInactivityTimeout(WORKSPACE_IDLE_MS * 2);
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
    await retry(
      async () => {
        const p = await c.exec(["true"]);
        await p.exitCode;
      },
      600,
      50
    );
    return CONTAINER;
  }

  async exec(cmd: string[], opts: Spawn) {
    await this.up();
    if (this.remote) return this.remoteExec(cmd, opts);
    const p = await this.box.exec(cmd, { ...opts, stdin: "pipe", stdout: "pipe", stderr: "ignore" });
    if (!p.stdin || !p.stdout) throw new Error("exec returned no pipes");
    return { stdin: p.stdin, stdout: p.stdout };
  }

  async serve(key: string, port: number, cmd: string[], opts: Spawn) {
    await this.up();
    if (this.remote) {
      const r = await this.request({ t: "serve", key, port, cmd, ...opts });
      if (r.code !== 0) throw new Error(`serve: ${r.out}`);
      return r.out === "started";
    }
    const alive = await this.sh(own(key));
    if (alive.code === 0) return false;
    const env = { ...opts.env, OLO_SERVE: key };
    const p = await this.box.exec(["sh", "-c", DAEMON, pidfile(key), ...cmd], { ...opts, env });
    await p.exitCode;
    await retry(
      async () => {
        const r = await this.box.getTcpPort(port).fetch("http://olo/readyz");
        if (!r.ok) throw new Error(`not ready: ${r.status}`);
      },
      200,
      50
    );
    return true;
  }

  async stop(key: string) {
    if (this.remote) this.send({ t: "kill", id: key });
    else if (this.box.running) await this.sh(`${own(key)} && kill $p; rm -f ${pidfile(key)}`);
  }

  async run(cmd: string, stdin?: string) {
    await this.up();
    return await this.sh(cmd, stdin);
  }

  async sh(cmd: string, stdin?: string) {
    if (this.remote) return await this.request({ t: "run", cmd, stdin });
    const input = stdin === undefined ? undefined : new Blob([stdin]).stream();
    const p = await this.box.exec(["sh", "-c", cmd], { stderr: "combined", stdin: input });
    const o = await p.output();
    return { code: o.exitCode, out: new TextDecoder().decode(o.stdout) };
  }

  async files(base: string, files: Record<string, string>) {
    await this.up();
    await Promise.all(
      Object.entries(files).map(async ([path, content]) => await this.sh(write(`${base}/${path}`), content))
    );
  }

  async snapshot() {
    this.snapping ??= this.takeSnapshot();
    try {
      return await this.snapping;
    } finally {
      this.snapping = undefined;
    }
  }

  async takeSnapshot() {
    if (this.remote) throw new Error("remote workspaces cannot be snapshotted or forked");
    await this.up();
    return await this.box.snapshotContainer({ name: `ws-${this.kv.get<string>("id")}-${Date.now()}` });
  }

  async pause() {
    if (this.remote) return { ...this.info(), error: "remote workspaces cannot pause", pause_ms: 0 };
    if (!this.box.running) return { ...this.info(), pause_ms: 0 };
    const t = Date.now();
    this.kv.put("snapshot", await this.box.snapshotContainer({ name: `pause-${this.kv.get<string>("id")}-${t}` }));
    await this.box.destroy();
    return { ...this.info(), pause_ms: Date.now() - t };
  }

  async destroy() {
    this.socket?.close(4001, "destroyed");
    await this.ctx.storage.deleteAlarm();
    if (!this.remote && this.box.running) await this.box.destroy();
    return { ok: true };
  }

  async alarm() {
    if (this.remote || !this.box.running) return;
    const idle = Date.now() - (this.kv.get<number>("active") ?? 0) > WORKSPACE_IDLE_MS;
    const procs = idle ? await this.sh(BUSY) : undefined;
    if (procs && Number(procs.out) <= 2) {
      await this.pause();
      return;
    }
    await this.box.setInactivityTimeout(WORKSPACE_IDLE_MS * 2);
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }

  override async fetch(req: Request) {
    const { pathname } = new URL(req.url);
    const authorization = req.headers.get("authorization") ?? "";
    if (pathname.startsWith("/port/")) return await this.port(Number(pathname.split("/")[2]), authorization);
    if (!this.remote || (await sha256(authorization.replace(/^Bearer /u, ""))) !== this.kv.get<string>("token")) {
      return json({ error: "unauthorized" }, 401);
    }
    for (const ws of this.ctx.getWebSockets()) ws.close(4000, "replaced");
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  async port(port: number, authorization: string) {
    await this.up();
    if (!this.remote) {
      const headers = { upgrade: "websocket", authorization };
      return await this.box.getTcpPort(port).fetch(new Request("http://olo/", { headers }));
    }
    const id = crypto.randomUUID();
    const { 0: client, 1: server } = new WebSocketPair();
    server.accept();
    this.bridges.set(id, server);
    this.need({ t: "open", id, port, authorization });
    server.addEventListener("message", (e) => {
      this.send({ t: "msg", id, data: String(e.data) });
    });
    server.addEventListener("close", () => {
      if (this.bridges.delete(id)) this.send({ t: "close", id });
    });
    return new Response(null, { status: 101, webSocket: client });
  }

  send(m: Wire) {
    const ws = this.socket;
    ws?.send(JSON.stringify(m));
    return ws !== undefined;
  }

  need(m: Wire) {
    if (!this.send(m)) throw new Error(OFFLINE);
  }

  remoteExec(cmd: string[], opts: Spawn) {
    const id = crypto.randomUUID();
    const out = new TransformStream<Uint8Array, Uint8Array>();
    const dec = new TextDecoder();
    this.procs.set(id, { out: out.writable.getWriter(), seq: 0 });
    this.need({ t: "spawn", id, cmd, ...opts });
    const stdin = new WritableStream<Uint8Array>({
      write: (chunk) => this.need({ t: "in", id, data: dec.decode(chunk, { stream: true }) }),
      close: () => this.need({ t: "eof", id }),
    });
    return { stdin, stdout: out.readable };
  }

  async request(frame: Record<string, Wire>) {
    const id = crypto.randomUUID();
    const { promise, resolve } = Promise.withResolvers<Ran>();
    this.runs.set(id, resolve);
    this.need({ ...frame, id });
    return await promise;
  }

  webSocketMessage(_ws: WebSocket, raw: string | ArrayBuffer) {
    const m = parseFrame(raw instanceof ArrayBuffer ? new TextDecoder().decode(raw) : raw);
    if (m.t === "hello") return this.hello(m.root, m.procs);
    if (m.t === "ran") {
      this.runs.get(m.id)?.(m);
      this.runs.delete(m.id);
      return;
    }
    if (m.t === "msg") return this.bridges.get(m.id)?.send(m.data);
    if (m.t === "close") {
      this.bridges.get(m.id)?.close();
      this.bridges.delete(m.id);
      return;
    }
    const p = this.procs.get(m.id);
    if (!p) return;
    if (m.t === "exit") return this.end(m.id);
    if (m.seq <= p.seq) return;
    p.seq = m.seq;
    void p.out.write(enc.encode(m.data));
  }

  hello(root: string, remote: readonly { id: string; seq: number }[]) {
    clearTimeout(this.offline);
    this.kv.put("root", root);
    if (this.kv.get("offline") !== undefined) this.ctx.waitUntil(this.notify("reconnected"));
    this.kv.delete("offline");
    const alive = new Set(remote.map((r) => r.id));
    for (const id of this.procs.keys()) if (!alive.has(id)) this.end(id);
    for (const r of remote) {
      const p = this.procs.get(r.id);
      this.send(p ? { t: "resume", id: r.id, from: p.seq + 1 } : { t: "kill", id: r.id });
    }
  }

  end(id: string) {
    void this.procs.get(id)?.out.close();
    this.procs.delete(id);
  }

  async lost() {
    if (this.socket !== undefined) return;
    await this.notify("lost");
    for (const id of this.procs.keys()) this.end(id);
  }

  async notify(kind: Notice) {
    await Promise.all(this.sessions.map(async (id) => await this.ctx.exports.Session.getByName(id).notice(kind)));
  }

  webSocketClose(ws: WebSocket, code: number) {
    if (code !== 4000) ws.close();
    if (this.socket !== undefined) return;
    for (const b of this.bridges.values()) b.close(1012, OFFLINE);
    this.bridges.clear();
    for (const resolve of this.runs.values()) resolve({ code: -1, out: OFFLINE });
    this.runs.clear();
    this.kv.put("offline", Date.now());
    this.ctx.waitUntil(this.notify("disconnected"));
    this.offline = setTimeout(() => this.ctx.waitUntil(this.lost()), OFFLINE_MS);
  }
}

export class Session extends DurableObject<Env> {
  sql = this.ctx.storage.sql;
  kv = this.ctx.storage.kv;
  waiters = new Set<(type: string) => void>();
  h: AnyHarness | undefined;
  conn: Conn | undefined;
  connecting: Promise<void> | undefined;
  chain = Promise.resolve();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql.exec(
      "create table if not exists events (seq integer primary key autoincrement, t integer, type text, data text)"
    );
    if (this.kv.get("h:turn") !== undefined) this.ctx.waitUntil(this.warm());
  }

  get config() {
    const c = this.kv.get<Config>("config");
    if (!c) throw new Error("no session");
    return c;
  }

  get gen() {
    return this.kv.get<number>("gen") ?? 0;
  }

  get workspace() {
    return this.ctx.exports.Workspace.getByName(this.config.workspace);
  }

  get token() {
    const token = this.kv.get<string>("token") ?? crypto.randomUUID();
    this.kv.put("token", token);
    return token;
  }

  get port() {
    const port =
      this.kv.get<number>("port") ?? 20_000 + ((crypto.getRandomValues(new Uint16Array(1))[0] ?? 0) % 40_000);
    this.kv.put("port", port);
    return port;
  }

  append(e: Event) {
    const { type, ...data } = e;
    this.sql.exec("insert into events (t, type, data) values (?, ?, ?)", Date.now(), type, JSON.stringify(data));
    if (type === "session.idle") this.kv.put("idleAt", Date.now());
    for (const w of this.waiters) w(type);
  }

  harness() {
    if (this.h) return this.h;
    const io: Io = {
      write: async (m) => await this.write(`${JSON.stringify(m)}\n`),
      emit: (e) => this.append(e),
      get: (key) => this.kv.get<string>(`h:${key}`),
      set: (key, value) => {
        if (value === undefined) this.kv.delete(`h:${key}`);
        else this.kv.put(`h:${key}`, value);
      },
      hookCommand: (index) => this.hookCommand(index),
    };
    const { agent } = this.config;
    this.h = new harnesses[agent.harness](agent, io);
    return this.h;
  }

  hookCommand(index: number) {
    const { id, origin, secret, agent } = this.config;
    const url = `${origin}/sessions/${id}/hook?h=${index}&t=${secret}`;
    const seconds = agent.hooks?.[index]?.timeout ?? 30;
    return `curl -sS --max-time ${seconds} -H 'content-type: application/json' --data-binary @- '${url}'`;
  }

  async create(id: string, b: NewSession & { workspace: string; origin: string }) {
    const { workspace, agent, account, origin } = b;
    const secret = crypto.randomUUID();
    this.kv.put("config", { id, workspace, agent, account, status: "active", origin, secret } satisfies Config);
    this.append({ type: "session.created", id, workspace, agent });
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
    this.ctx.waitUntil(b.input === undefined ? this.warm() : this.send({ text: b.input }));
    return { id, workspace };
  }

  info() {
    const { id, workspace, agent, account, status } = this.config;
    const running = this.h?.running ?? false;
    const connected = this.conn !== undefined;
    return { id, workspace, agent, account, status, running, connected, version: this.env.VERSION.id };
  }

  async warm() {
    try {
      await this.connect();
    } catch (error) {
      this.append({ type: "session.error", message: String(error) });
    }
  }

  async connect() {
    if (this.conn && !this.connecting) return;
    this.connecting ??= this.spawn();
    try {
      await this.connecting;
    } finally {
      this.connecting = undefined;
    }
  }

  async spawn() {
    const { id, account } = this.config;
    const cred = await this.ctx.exports.Account.getByName(account).credential();
    const ws = this.workspace;
    const t = Date.now();
    const dirs = await ws.up(id);
    this.append({ type: "workspace.ready", ms: Date.now() - t });
    const home = `${dirs.home}/${id}`;
    const h = this.harness();
    h.pending.clear();
    h.cwd = dirs.cwd;
    const gen = this.gen + 1;
    this.kv.put("gen", gen);
    const { port } = this;
    const spec: Spec = h.cmd(home, { host: dirs.host, port, hash: await sha256(this.token) });
    await ws.files(home, { ...cred.files, ...spec.files });
    const opts = { env: { ...cred.env, ...spec.env, HOME: home }, cwd: dirs.cwd };
    if (h.socket) {
      const fresh = await ws.serve(id, port, spec.cmd, opts);
      this.conn = await this.dial(gen);
      await h.start(fresh);
      return;
    }
    const p = await ws.exec(spec.cmd, opts);
    const w = p.stdin.getWriter();
    this.conn = { write: async (d) => await w.write(enc.encode(d)), close: async () => await w.close() };
    this.ctx.waitUntil(this.pump(gen, p.stdout));
    await h.start(true);
  }

  async dial(gen: number) {
    const headers = { upgrade: "websocket", authorization: `Bearer ${this.token}` };
    const r = await this.workspace.fetch(new Request(`http://olo/port/${this.port}`, { headers }));
    const socket = r.webSocket;
    if (!socket) throw new Error(`harness socket: ${r.status} ${await r.text()}`);
    socket.accept();
    socket.addEventListener("message", (e) => {
      this.chain = this.chain.then(async () => await this.line(gen, String(e.data)));
    });
    socket.addEventListener("close", () => this.drop(gen));
    return { write: (d: string) => socket.send(d), close: () => socket.close() };
  }

  drop(gen: number) {
    if (gen !== this.gen) return;
    this.conn = undefined;
    if (this.h?.running === true) this.ctx.waitUntil(this.reconnect());
  }

  async reconnect() {
    try {
      await this.connect();
    } catch (error) {
      await this.close(error instanceof Error ? error.message : String(error));
    }
  }

  async pump(gen: number, out: ReadableStream) {
    try {
      for await (const l of lines(out)) await this.line(gen, l);
    } finally {
      this.exit(gen);
    }
  }

  async write(data: string) {
    if (!this.conn) throw new Error("harness not running");
    await this.conn.write(data);
  }

  async line(gen: number, l: string) {
    if (gen !== this.gen) return;
    const raw = parseLine(l);
    if (Option.isNone(raw)) {
      this.append({ type: "agent.stdout", line: l.slice(0, 2000) });
      return;
    }
    try {
      await this.harness().line(raw.value);
    } catch (error) {
      this.append({ type: "session.error", message: String(error) });
    }
  }

  exit(gen: number) {
    if (gen !== this.gen) return;
    this.conn = undefined;
    this.append({ type: "agent.exited", reason: "harness exited" });
    this.harness().complete({ error: "harness exited" });
  }

  async notice(kind: Notice) {
    if (this.config.status === "ended") return;
    if (kind === "lost") await this.close(LOST);
    else this.append({ type: `workspace.${kind}` });
  }

  async hook(index: number, secret: string, native: string) {
    const { id, agent } = this.config;
    if (secret !== this.config.secret) throw new Error("bad hook secret");
    const hook = agent.hooks?.[index];
    const h = this.harness();
    const payload = parseStored(native);
    const call = hook === undefined ? null : h.hookCall(hook.on, payload);
    if (hook === undefined || call === null) return "{}";
    const t = Date.now();
    const r = await webhook(hook, { session: id, on: hook.on, ...call, native: payload });
    this.append({ type: "hook", on: hook.on, ...call, ...r, ms: Date.now() - t });
    return JSON.stringify(h.hookOutput(hook.on, r.decision, payload));
  }

  message(m: Msg) {
    this.ctx.waitUntil(this.send(m));
    return { ok: true };
  }

  async send(m: Msg) {
    if (this.config.status === "ended") return;
    const dup =
      m.id !== undefined &&
      this.sql.exec("select 1 from events where type = 'message' and json_extract(data, '$.id') = ?", m.id).toArray()
        .length > 0;
    if (dup) return;
    this.append({ type: "message", ...m });
    try {
      await retry(
        async (attempt) => {
          if (attempt > 0) await this.close("reconnect");
          await this.connect();
          await this.harness().send(m);
        },
        2,
        0
      );
    } catch (error) {
      await this.close(String(error));
      this.append({ type: "session.error", message: String(error) });
    }
  }

  async update(patch: Patch) {
    const t = Date.now();
    const { config } = this;
    const agent = { ...config.agent, ...patch };
    if (this.conn) await this.harness().apply(agent);
    if (this.h) this.h.agent = agent;
    this.kv.put("config", { ...config, agent });
    const ms = Date.now() - t;
    this.append({ type: "agent.updated", agent, ms });
    return { agent, ms };
  }

  async restart(account?: string) {
    if (account !== undefined) this.kv.put("config", { ...this.config, account });
    await this.close("restart");
    this.h = undefined;
    this.ctx.waitUntil(this.warm());
    return { ok: true };
  }

  async interrupt() {
    await this.harness().stop();
    return { ok: true };
  }

  async close(reason = "closed") {
    this.kv.put("gen", this.gen + 1);
    const { conn } = this;
    this.conn = undefined;
    if (conn) this.append({ type: "agent.exited", reason });
    this.h?.complete({ error: reason });
    await Promise.resolve(conn?.close()).catch(String);
    if (this.harness().socket) await this.workspace.stop(this.config.id).catch(String);
    return { ok: true };
  }

  async events(after: number, types: string[], wait: number) {
    const match = (type: string) =>
      types.length === 0 || types.some((p) => (p.endsWith("*") ? type.startsWith(p.slice(0, -1)) : type === p));
    const read = () =>
      this.sql
        .exec<{ seq: number; t: number; type: string; data: string }>(
          "select * from events where seq > ? order by seq",
          after
        )
        .toArray()
        .filter((e) => match(e.type))
        .map((e) => ({ ...e, data: parseStored(e.data) }));
    const events = read();
    if (events.length === 0 && wait > 0) {
      const { promise, resolve } = Promise.withResolvers<boolean>();
      const wake = (type: string) => {
        if (match(type)) resolve(true);
      };
      const timer = setTimeout(() => resolve(false), wait);
      this.waiters.add(wake);
      await promise;
      this.waiters.delete(wake);
      clearTimeout(timer);
      events.push(...read());
    }
    const last = this.sql.exec<{ seq: number | null }>("select max(seq) as seq from events").one().seq ?? after;
    return { events, next: events.at(-1)?.seq ?? Math.max(after, last) };
  }

  async end() {
    if (this.config.status === "ended") return { ok: true };
    await this.close("ended");
    this.kv.put("config", { ...this.config, status: "ended" });
    await this.ctx.storage.deleteAlarm();
    this.append({ type: "session.ended" });
    return { ok: true };
  }

  async alarm() {
    if (this.config.status === "ended") return;
    const idle = Date.now() - (this.kv.get<number>("idleAt") ?? Date.now()) > SESSION_IDLE_MS;
    if (this.conn !== undefined && this.h?.running !== true && idle) await this.close("idle");
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }
}
