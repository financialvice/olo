import { AsyncLocalStorage } from "node:async_hooks";

import { DurableObject } from "cloudflare:workers";
import { Option, Schema } from "effect";

import { Agy } from "./agy.ts";
import { Decision } from "./api.ts";
import type { Agent, AgentPatch, Event, Hook, HookCall, HookOn, Msg, NewSession } from "./api.ts";
import { Claude } from "./claude.ts";
import { Codex } from "./codex.ts";
import type { Io, Spec } from "./harness.ts";
import { retry, scoped, sha256, uuid } from "./util.ts";
import { LOST } from "./workspace.ts";
import type { Notice } from "./workspace.ts";

const harnesses = { claude: Claude, codex: Codex, agy: Agy };
type AnyHarness = Claude | Codex | Agy;
interface Conn {
  write: (data: string) => void | Promise<void>;
  close: () => void | Promise<void>;
}
interface Cause {
  k: string;
  n: number;
  w: number;
  line?: number;
}
type Item = Msg & { id: string; key: string; sent?: number };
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
  user: string;
  secret: string;
}

const IDLE_MS = 10 * 60_000;
const TICK_MS = 60_000;
const BEAT_MS = 5000;
const EXITED = 4002;
const Json = Schema.fromJsonString(Schema.Json);
const parseLine = Schema.decodeUnknownOption(Json);
const parseJson = Schema.decodeUnknownSync(Json);
const decision = Schema.decodeUnknownSync(Schema.fromJsonString(Decision));
const answered = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Struct({ decision: Decision, error: Schema.NullOr(Schema.String) }))
);
const cause = new AsyncLocalStorage<Cause>();
const caused = () => {
  const c = cause.getStore();
  if (c === undefined) return crypto.randomUUID();
  c.n += 1;
  return `${c.k}:${c.n}`;
};
const clean = (error: string) => error.replace(/^Error: /u, "");

const webhook = async (hook: Hook, payload: Payload, key: string) => {
  try {
    const r = await fetch(hook.url, {
      method: "POST",
      headers: { "content-type": "application/json", "idempotency-key": key, ...hook.headers },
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

export class Session extends DurableObject<Env> {
  sql = this.ctx.storage.sql;
  kv = this.ctx.storage.kv;
  waiters = new Set<(type: string) => void>();
  h: AnyHarness | undefined;
  conn: Conn | undefined;
  connecting: Promise<void> | undefined;
  chain: Promise<unknown> = Promise.resolve();
  outbox: Promise<unknown> = Promise.resolve();
  posted = new Set<string>();
  io: Io = {
    write: async (m) => await this.write(`${JSON.stringify(m)}\n`),
    emit: (e) => {
      this.append(e);
    },
    get: (key) => this.kv.get<string>(`h:${key}`),
    ack: (key) => {
      for (const [k, m] of this.kv.list<Item>({ prefix: "inbox:" })) if (m.key === key) this.kv.delete(k);
    },
    set: (key, value) => {
      if (key === "turn") this.mark(value);
      if (value === undefined) this.kv.delete(`h:${key}`);
      else this.kv.put(`h:${key}`, value);
      if (key === "turn" && value !== undefined) this.beat();
    },
    hookCommand: (index) => this.hookCommand(index),
    models: (models) => {
      const { user, account } = this.config;
      this.ctx.waitUntil(this.ctx.exports.Account.getByName(scoped(user, account)).models(models));
    },
  };

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql.exec(
      "create table if not exists events (seq integer primary key autoincrement, t integer, type text, data text, key text)"
    );
    const keyed = this.sql.exec("select 1 from pragma_table_info('events') where name = 'key'").toArray().length > 0;
    if (!keyed) this.sql.exec("alter table events add column key text");
    this.sql.exec("create unique index if not exists events_key on events (key)");
    this.wake();
  }

  get busy() {
    return (
      this.kv.get("h:turn") !== undefined ||
      this.kv.list({ prefix: "inbox:", limit: 1 })[Symbol.iterator]().next().done !== true
    );
  }

  beat() {
    this.ctx.waitUntil(this.ctx.storage.setAlarm(Date.now() + BEAT_MS));
  }

  wake() {
    if (this.kv.list({ prefix: "inbox:", limit: 1 })[Symbol.iterator]().next().done !== true) this.deliver();
    if (this.kv.get("h:turn") !== undefined && !this.conn) this.ctx.waitUntil(this.warm());
  }

  get config() {
    const c = this.kv.get<Config>("config");
    if (!c) throw new Error("session not found");
    return c;
  }

  get gen() {
    return this.kv.get<number>("gen") ?? 0;
  }

  get epoch() {
    return this.kv.get<number>("epoch") ?? 0;
  }

  mark(turn?: string) {
    const line = cause.getStore()?.line ?? this.cursor;
    const was = this.kv.get("h:turn") !== undefined;
    if (turn !== undefined && !was) this.kv.put("turnFrom", line);
    if (turn === undefined && was) this.ctx.waitUntil(this.workspace.trim(this.config.id, line));
  }

  get workspace() {
    const { user, workspace } = this.config;
    return this.ctx.exports.Workspace.getByName(scoped(user, workspace));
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

  harness(cwd?: string) {
    const { agent } = this.config;
    if (cwd !== undefined || !this.h) this.h = new harnesses[agent.harness](agent, this.io, cwd);
    return this.h;
  }

  append(e: Event, key = caused()) {
    const { type, ...data } = e;
    const added = this.sql
      .exec(
        "insert into events (key, t, type, data) values (?, ?, ?, ?) on conflict do nothing returning seq",
        key,
        Date.now(),
        type,
        JSON.stringify(data)
      )
      .toArray();
    if (added.length === 0) return false;
    if (type === "session.idle") this.kv.put("idleAt", Date.now());
    for (const w of this.waiters) w(type);
    return true;
  }

  hookCommand(index: number) {
    const { id, origin, secret, agent, user } = this.config;
    const url = `${origin}/hooks/${scoped(user, id)}?h=${index}&t=${secret}`;
    const seconds = agent.hooks?.[index]?.timeout ?? 30;
    return `curl -sS --max-time ${seconds} -H 'content-type: application/json' --data-binary @- '${url}'`;
  }

  async create(id: string, b: NewSession & { workspace: string; origin: string; user: string }) {
    const { workspace, agent, account, origin, user } = b;
    const secret = crypto.randomUUID();
    this.kv.put("config", { id, workspace, agent, account, status: "active", origin, secret, user } satisfies Config);
    this.append({ type: "session.created", id, workspace, agent, account });
    await this.ctx.storage.setAlarm(Date.now() + TICK_MS);
    if (b.input === undefined) this.ctx.waitUntil(this.warm());
    else await this.message({ text: b.input });
    return { id, workspace };
  }

  info() {
    const { id, workspace, agent, account, status } = this.config;
    const running = this.kv.get("h:turn") !== undefined;
    const connected = this.conn !== undefined;
    const first = this.sql
      .exec<{ text: string }>("select json_extract(data, '$.text') as text from events where type = 'message' limit 1")
      .toArray();
    const { t } = this.sql.exec<{ t: number }>("select max(t) as t from events").one();
    const title = first[0]?.text ?? null;
    return {
      id,
      workspace,
      agent,
      account,
      status,
      running,
      connected,
      title,
      updated: t,
      version: this.env.VERSION.id,
    };
  }

  async warm() {
    try {
      await retry(async () => await this.connect(), 3, 1000);
    } catch (error) {
      await this.fail(String(error));
    }
  }

  async fail(error: string) {
    const turn = this.h?.running === true;
    await this.close(clean(error));
    if (!turn) this.append({ type: "session.error", message: clean(error) });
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
    const { id, account, user } = this.config;
    const cred = await this.ctx.exports.Account.getByName(scoped(user, account)).credential();
    const ws = this.workspace;
    const t = Date.now();
    const dirs = await ws.up(scoped(user, id));
    this.append({ type: "workspace.ready", ms: Date.now() - t });
    const gen = this.gen + 1;
    this.kv.put("gen", gen);
    const h = this.harness(dirs.cwd);
    const home = `${dirs.home}/${id}`;
    const { port } = this;
    const spec: Spec = h.cmd({ home, port, hash: await sha256(this.token) });
    await ws.files(home, { ...cred.files, ...spec.files });
    const opts = { env: { ...cred.env, ...spec.env, HOME: home }, cwd: dirs.cwd };
    const serve = async () =>
      await ws.serve(id, spec.cmd, opts, h.socket ? port : undefined, h.socket ? this.token : undefined);
    let fresh = await serve();
    if (!fresh && this.kv.get("ready") !== true) {
      await ws.stop(id);
      fresh = await serve();
    }
    if (fresh) {
      this.kv.put("epoch", this.epoch + 1);
      this.kv.put("cursor", 0);
      this.kv.delete("ready");
    }
    const turn = this.kv.get("h:turn") !== undefined;
    const from = fresh ? 0 : Math.min(turn ? (this.kv.get<number>("turnFrom") ?? 0) : this.cursor, this.cursor);
    await cause.run({ k: `${this.epoch}:spawn`, n: 0, w: 0 }, async () => {
      h.recover(fresh);
      const { conn, synced } = await this.dial(gen, id, from);
      this.conn = conn;
      await synced;
      await h.start(fresh);
    });
    this.kv.put("ready", true);
  }

  get cursor() {
    return this.kv.get<number>("cursor") ?? 0;
  }

  async dial(gen: number, id: string, from: number) {
    const headers = { upgrade: "websocket", authorization: `Bearer ${this.token}` };
    const r = await this.workspace.fetch(new Request(`http://olo/proc/${id}?from=${from}`, { headers }));
    const socket = r.webSocket;
    if (!socket) throw new Error(`harness socket: ${r.status} ${await r.text()}`);
    socket.accept();
    const synced = Promise.withResolvers<boolean>();
    let line = from;
    socket.addEventListener("message", (e) => {
      const data = String(e.data);
      const i = line;
      if (data !== "") line += 1;
      this.chain = this.chain.then(async () => await (data === "" ? synced.resolve(true) : this.consume(gen, data, i)));
    });
    const lost = (code?: number) => {
      synced.resolve(false);
      if (gen !== this.gen) return;
      if (code === EXITED) {
        this.chain = this.chain.then(async () => await this.close("harness exited"));
        return;
      }
      this.conn = undefined;
      if (this.h?.running === true) this.ctx.waitUntil(this.warm());
    };
    socket.addEventListener("close", (e) => lost(e.code));
    socket.addEventListener("error", () => lost());
    return { conn: { write: (d: string) => socket.send(d), close: () => socket.close() }, synced: synced.promise };
  }

  async consume(gen: number, data: string, line: number) {
    if (gen !== this.gen) return;
    await cause.run({ k: `${this.epoch}:${line}`, n: 0, w: 0, line }, async () => await this.line(data));
    if (gen === this.gen) this.kv.put("cursor", line + 1);
  }

  async write(d: string) {
    if (!this.conn) throw new Error("harness not running");
    const c = cause.getStore();
    if (c !== undefined) c.w += 1;
    await this.conn.write(JSON.stringify({ k: c === undefined ? undefined : `${c.k}#${c.w}`, d }));
  }

  async line(l: string) {
    const raw = parseLine(l);
    if (Option.isNone(raw)) {
      this.append({ type: "agent.stdout", line: l.slice(0, 2000) });
      return;
    }
    try {
      await this.harness().line(raw.value);
    } catch (error) {
      this.append({ type: "session.error", message: clean(String(error)) });
    }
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
    const payload = parseJson(native);
    const call = hook === undefined ? null : h.hooks.call(hook.on, payload);
    if (hook === undefined || call === null) return "{}";
    const t = Date.now();
    const turn = this.kv.get<number>("turnFrom") ?? 0;
    const key = `hook:${await sha256(`${this.epoch}:${turn}:${index}:${native}`)}`;
    const [prior] = this.sql.exec<{ data: string }>("select data from events where key = ?", key).toArray();
    const r =
      prior === undefined
        ? await webhook(hook, { session: id, on: hook.on, ...call, native: payload }, key)
        : answered(prior.data);
    this.append({ type: "hook", on: hook.on, ...call, ...r, ms: Date.now() - t }, key);
    return JSON.stringify(h.hooks.output(hook.on, r.decision, payload));
  }

  async message(m: Msg) {
    const id = m.id ?? crypto.randomUUID();
    const key = /^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/iu.test(id) ? id : uuid(await sha256(id));
    if (this.config.status === "ended" || !this.append({ type: "message", ...m, id }, `msg:${id}`)) return { id };
    this.kv.put(`inbox:${Date.now().toString().padStart(15, "0")}:${id}`, { ...m, id, key } satisfies Item);
    this.beat();
    this.deliver();
    return { id };
  }

  deliver() {
    this.outbox = this.outbox.then(async () => await this.flush());
    this.ctx.waitUntil(this.outbox);
  }

  async flush() {
    if (this.config.status === "ended") return;
    try {
      await this.connect();
    } catch (error) {
      for (const [k] of this.kv.list({ prefix: "inbox:" })) this.kv.delete(k);
      await this.fail(String(error));
      return;
    }
    const h = this.harness();
    const { epoch } = this;
    const next = [...this.kv.list<Item>({ prefix: "inbox:" })].find(([k]) => !this.posted.has(`${epoch}:${k}`));
    if (next === undefined) return;
    const [k, m] = next;
    this.posted.add(`${epoch}:${k}`);
    if (m.sent !== undefined && m.sent !== epoch && !h.dedupes) {
      this.kv.delete(k);
      this.append({ type: "session.error", message: `harness restarted; message ${m.id} may not have been processed` });
    } else {
      this.kv.put(k, { ...m, sent: epoch });
      await cause.run({ k: `${epoch}:msg:${m.id}`, n: 0, w: 0 }, async () => await h.send(m));
    }
    this.deliver();
  }

  async update(patch: AgentPatch) {
    const t = Date.now();
    const { config } = this;
    const agent = { ...config.agent, ...patch };
    if (this.conn && this.h) {
      await this.h.apply(agent);
      this.h.agent = agent;
    }
    this.kv.put("config", { ...config, agent });
    const ms = Date.now() - t;
    this.append({ type: "agent.updated", agent, ms });
    return { agent, ms };
  }

  async restart(account?: string) {
    if (account !== undefined) this.kv.put("config", { ...this.config, account });
    await this.close("restart");
    this.ctx.waitUntil(this.warm());
    return { ok: true };
  }

  async interrupt() {
    await this.h?.stop();
    return { ok: true };
  }

  async close(reason = "closed") {
    this.kv.put("gen", this.gen + 1);
    const { conn } = this;
    this.conn = undefined;
    if (conn) this.append({ type: "agent.exited", reason });
    this.h?.complete({ error: reason });
    await Promise.resolve(conn?.close()).catch(String);
    await this.workspace.stop(this.config.id).catch(String);
    return { ok: true };
  }

  async events(after: number, types: Array<string>, wait: number) {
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
        .map((e) => ({ ...e, data: parseJson(e.data) }));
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
    const idle = Date.now() - (this.kv.get<number>("idleAt") ?? Date.now()) > IDLE_MS;
    if (this.conn !== undefined && this.h?.running !== true && idle) await this.close("idle");
    this.wake();
    await this.ctx.storage.setAlarm(Date.now() + (this.busy ? BEAT_MS : TICK_MS));
  }
}
