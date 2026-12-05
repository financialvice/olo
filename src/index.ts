import { DurableObject } from "cloudflare:workers";
import { Option, Schema } from "effect";

import { Agent, Msg, harnesses, retry } from "./harness.ts";
import type { AnyHarness, Event, Io } from "./harness.ts";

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
const body = {
  cred: Schema.decodeUnknownSync(Schema.fromJsonString(Cred)),
  workspace: Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Struct({ from: Schema.optional(Schema.String) }))),
  exec: Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Struct({ cmd: Schema.String }))),
  session: Schema.decodeUnknownSync(Schema.fromJsonString(NewSession)),
  message: Schema.decodeUnknownSync(Schema.fromJsonString(Msg)),
};
const Json = Schema.fromJsonString(Schema.Json);
const parseLine = Schema.decodeUnknownOption(Json);
const parseStored = Schema.decodeUnknownSync(Json);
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
interface Config {
  id: string;
  workspace: string;
  agent: Agent;
  account: string;
  status: "active" | "ended";
}

const WORKSPACE_IDLE_MS = 5 * 60_000;
const SESSION_IDLE_MS = 10 * 60_000;
const DAY_MS = 24 * 3_600_000;
const CODEX_AUTH = ".codex/auth.json";
const enc = new TextEncoder();
const json = (data: Parameters<typeof Response.json>[0], status = 200) => Response.json(data, { status });
const quote = (s: string) => `'${s.replaceAll("'", String.raw`'\''`)}'`;
const write = (path: string) => `mkdir -p "$(dirname ${quote(path)})" && cat > ${quote(path)}`;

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

const createWorkspace = async (ctx: ExecutionContext, from?: string) => {
  const id = crypto.randomUUID();
  const snapshot = from === undefined ? undefined : await ctx.exports.Workspace.getByName(from).snapshot();
  return await ctx.exports.Workspace.getByName(id).init(id, snapshot);
};

const workspaces = async (req: Request, ctx: ExecutionContext, id: string | undefined, sub: string, path: string) => {
  if (id === undefined) return json(await createWorkspace(ctx, body.workspace(await req.text()).from), 201);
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
    return json(await ctx.exports.Session.getByName(sid).create(sid, { ...b, workspace }), 201);
  }
  const s = ctx.exports.Session.getByName(id);
  const q = url.searchParams;
  const route = `${req.method} ${sub}`;
  if (route === "GET ") return json(await s.info());
  if (route === "GET events") {
    const wait = Math.min(Number(q.get("wait") ?? 0), 55) * 1000;
    return json(await s.events(Number(q.get("after") ?? 0), q.get("types")?.split(",") ?? [], wait));
  }
  if (route === "POST messages") return json(await s.message(body.message(await req.text())), 202);
  if (route === "POST interrupt") return json(await s.interrupt());
  if (route === "POST close") return json(await s.close());
  if (route === "DELETE ") return json(await s.end());
  return json({ error: "not found" }, 404);
};

const route = async (req: Request, env: Env, ctx: ExecutionContext) => {
  if (req.headers.get("authorization") !== `Bearer ${env.OLO_TOKEN}`) return json({ error: "unauthorized" }, 401);
  const url = new URL(req.url);
  const [root, id, sub = "", ...rest] = url.pathname.split("/").filter(Boolean);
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
      if (Schema.isSchemaError(error)) return json({ error: error.message }, 400);
      throw error;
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

  get box() {
    const c = this.ctx.container;
    if (!c) throw new Error("workspace has no container");
    return c;
  }

  init(id: string, snapshot?: Snapshot) {
    this.kv.put("id", id);
    if (snapshot) this.kv.put("snapshot", snapshot);
    return { id, from: snapshot?.id ?? null };
  }

  info() {
    const { running } = this.box;
    const paused = !running && this.kv.get("snapshot") !== undefined;
    return { id: this.kv.get<string>("id") ?? null, running, paused, version: this.env.VERSION.id };
  }

  async up() {
    const c = this.box;
    this.kv.put("active", Date.now());
    if (c.running) return;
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
  }

  async exec(cmd: string[], opts: { env: Record<string, string>; cwd: string }) {
    await this.up();
    const p = await this.box.exec(cmd, { ...opts, stdin: "pipe", stdout: "pipe", stderr: "ignore" });
    if (!p.stdin || !p.stdout) throw new Error("exec returned no pipes");
    return { stdin: p.stdin, stdout: p.stdout };
  }

  async run(cmd: string, stdin?: string) {
    await this.up();
    return await this.sh(cmd, stdin);
  }

  async sh(cmd: string, stdin?: string) {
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
    await this.up();
    return await this.box.snapshotContainer({ name: `ws-${this.kv.get<string>("id")}-${Date.now()}` });
  }

  async pause() {
    if (!this.box.running) return { ...this.info(), pause_ms: 0 };
    const t = Date.now();
    this.kv.put("snapshot", await this.box.snapshotContainer({ name: `pause-${this.kv.get<string>("id")}-${t}` }));
    await this.box.destroy();
    return { ...this.info(), pause_ms: Date.now() - t };
  }

  async destroy() {
    await this.ctx.storage.deleteAlarm();
    if (this.box.running) await this.box.destroy();
    return { ok: true };
  }

  async alarm() {
    if (!this.box.running) return;
    const idle = Date.now() - (this.kv.get<number>("active") ?? 0) > WORKSPACE_IDLE_MS;
    const procs = idle ? await this.sh("grep -l '^PPid:\\s*0$' /proc/[0-9]*/status 2>/dev/null | wc -l") : undefined;
    if (procs && Number(procs.out) <= 2) {
      await this.pause();
      return;
    }
    await this.box.setInactivityTimeout(WORKSPACE_IDLE_MS * 2);
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }
}

export class Session extends DurableObject<Env> {
  sql = this.ctx.storage.sql;
  kv = this.ctx.storage.kv;
  waiters = new Set<(type: string) => void>();
  h: AnyHarness | undefined;
  pipe: WritableStreamDefaultWriter | undefined;
  connecting: Promise<void> | undefined;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql.exec(
      "create table if not exists events (seq integer primary key autoincrement, t integer, type text, data text)"
    );
  }

  get config() {
    const c = this.kv.get<Config>("config");
    if (!c) throw new Error("no session");
    return c;
  }

  get gen() {
    return this.kv.get<number>("gen") ?? 0;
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
      write: async (m) => {
        await this.write(`${JSON.stringify(m)}\n`);
      },
      emit: (e) => this.append(e),
      getId: () => this.kv.get<string>("hid"),
      setId: (id) => this.kv.put("hid", id),
    };
    const { agent } = this.config;
    this.h = new harnesses[agent.harness](agent, io);
    return this.h;
  }

  async create(id: string, b: NewSession & { workspace: string }) {
    this.kv.put("config", { id, workspace: b.workspace, agent: b.agent, account: b.account, status: "active" });
    this.append({ type: "session.created", id, workspace: b.workspace, agent: b.agent });
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
    this.ctx.waitUntil(b.input === undefined ? this.warm() : this.send({ text: b.input }));
    return { id, workspace: b.workspace };
  }

  info() {
    const { id, workspace, agent, account, status } = this.config;
    const running = this.h?.running ?? false;
    return {
      id,
      workspace,
      agent,
      account,
      status,
      running,
      connected: this.pipe !== undefined,
      version: this.env.VERSION.id,
    };
  }

  async warm() {
    try {
      await this.connect();
    } catch (error) {
      this.append({ type: "session.error", message: String(error) });
    }
  }

  async connect() {
    if (this.pipe && !this.connecting) return;
    this.connecting ??= this.spawn();
    try {
      await this.connecting;
    } finally {
      this.connecting = undefined;
    }
  }

  async spawn() {
    const { id, account, workspace } = this.config;
    const home = `/olo/sessions/${id}`;
    const cred = await this.ctx.exports.Account.getByName(account).credential();
    const ws = this.ctx.exports.Workspace.getByName(workspace);
    const t = Date.now();
    await ws.up();
    this.append({ type: "workspace.ready", ms: Date.now() - t });
    await ws.files(home, cred.files ?? {});
    const h = this.harness();
    h.pending.clear();
    const { cmd, env } = h.cmd(home);
    const gen = this.gen + 1;
    this.kv.put("gen", gen);
    const p = await ws.exec(cmd, { env: { ...cred.env, ...env, HOME: home }, cwd: "/workspace" });
    this.pipe = p.stdin.getWriter();
    this.ctx.waitUntil(this.pump(gen, p.stdout));
    await h.start();
  }

  async pump(gen: number, out: ReadableStream) {
    try {
      for await (const l of lines(out)) await this.line(gen, l);
    } finally {
      this.exit(gen);
    }
  }

  async write(data: string) {
    if (!this.pipe) throw new Error("harness not running");
    await this.pipe.write(enc.encode(data));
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
    this.pipe = undefined;
    this.append({ type: "agent.exited" });
    this.harness().complete({ error: "harness exited" });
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
          if (attempt > 0) await this.close();
          await this.connect();
          await this.harness().send(m);
        },
        2,
        0
      );
    } catch (error) {
      await this.close();
      this.append({ type: "session.error", message: String(error) });
    }
  }

  async interrupt() {
    await this.harness().stop();
    return { ok: true };
  }

  async close() {
    this.kv.put("gen", this.gen + 1);
    const { pipe } = this;
    this.pipe = undefined;
    await pipe?.close().catch(String);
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
    await this.close();
    this.kv.put("config", { ...this.config, status: "ended" });
    await this.ctx.storage.deleteAlarm();
    this.append({ type: "session.ended" });
    return { ok: true };
  }

  async alarm() {
    if (this.config.status === "ended") return;
    const idle = Date.now() - (this.kv.get<number>("idleAt") ?? Date.now()) > SESSION_IDLE_MS;
    if (this.pipe !== undefined && this.h?.running !== true && idle) await this.close();
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }
}
