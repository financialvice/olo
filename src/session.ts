import { DurableObject } from "cloudflare:workers";
import { Option, Schema } from "effect";

import { Agy } from "./agy.ts";
import { Decision } from "./api.ts";
import type { Agent, AgentPatch, Event, Hook, HookCall, HookOn, Msg, NewSession } from "./api.ts";
import { Claude } from "./claude.ts";
import { Codex } from "./codex.ts";
import type { Io, Spec } from "./harness.ts";
import { retry, scoped, sha256 } from "./util.ts";
import { LOST } from "./workspace.ts";
import type { Notice } from "./workspace.ts";

const harnesses = { claude: Claude, codex: Codex, agy: Agy };
type AnyHarness = Claude | Codex | Agy;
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
const clean = (error: string) => error.replace(/^Error: /u, "");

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

export class Session extends DurableObject<Env> {
  sql = this.ctx.storage.sql;
  kv = this.ctx.storage.kv;
  waiters = new Set<(type: string) => void>();
  h: AnyHarness | undefined;
  conn: Conn | undefined;
  connecting: Promise<void> | undefined;
  chain: Promise<unknown> = Promise.resolve();
  delivering = new Set<string>();
  io: Io = {
    write: async (m) => await this.write(`${JSON.stringify(m)}\n`),
    emit: (e) => this.append(e),
    get: (key) => this.kv.get<string>(`h:${key}`),
    set: (key, value) => {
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
      "create table if not exists events (seq integer primary key autoincrement, t integer, type text, data text)"
    );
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
    for (const [key, m] of this.kv.list<Msg>({ prefix: "inbox:" })) this.ctx.waitUntil(this.deliver(key, m));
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

  append(e: Event) {
    const { type, ...data } = e;
    this.sql.exec("insert into events (t, type, data) values (?, ?, ?)", Date.now(), type, JSON.stringify(data));
    if (type === "session.idle") this.kv.put("idleAt", Date.now());
    for (const w of this.waiters) w(type);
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
    this.append({ type: "session.created", id, workspace, agent });
    await this.ctx.storage.setAlarm(Date.now() + TICK_MS);
    this.ctx.waitUntil(b.input === undefined ? this.warm() : this.send({ text: b.input }));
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
    const serve = async () => await ws.serve(id, spec.cmd, opts, h.socket ? port : undefined);
    let fresh = await serve();
    if (!fresh && this.kv.get("ready") !== true) {
      await ws.stop(id);
      fresh = await serve();
    }
    if (fresh) this.kv.put("cursor", 0);
    if (fresh) this.kv.delete("ready");
    if (!h.socket) h.recover(fresh);
    this.conn = await this.dial(gen, h.socket ? `port/${port}` : `proc/${id}?from=${this.cursor}`);
    await h.start(fresh);
    this.kv.put("ready", true);
  }

  get cursor() {
    return this.kv.get<number>("cursor") ?? 0;
  }

  async dial(gen: number, path: string) {
    const headers = { upgrade: "websocket", authorization: `Bearer ${this.token}` };
    const r = await this.workspace.fetch(new Request(`http://olo/${path}`, { headers }));
    const socket = r.webSocket;
    if (!socket) throw new Error(`harness socket: ${r.status} ${await r.text()}`);
    socket.accept();
    socket.addEventListener("message", (e) => {
      this.chain = this.chain.then(async () => await this.consume(gen, String(e.data)));
    });
    const lost = (code?: number) => {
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
    return { write: (d: string) => socket.send(d), close: () => socket.close() };
  }

  async consume(gen: number, data: string) {
    await this.line(gen, data);
    if (gen === this.gen) this.kv.put("cursor", this.cursor + 1);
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
    const r = await webhook(hook, { session: id, on: hook.on, ...call, native: payload });
    this.append({ type: "hook", on: hook.on, ...call, ...r, ms: Date.now() - t });
    return JSON.stringify(h.hooks.output(hook.on, r.decision, payload));
  }

  message(m: Msg) {
    this.ctx.waitUntil(this.send(m));
    return { ok: true };
  }

  async send(m: Msg) {
    if (this.config.status === "ended") return;
    const seen =
      m.id !== undefined &&
      this.sql.exec("select 1 from events where type = 'message' and json_extract(data, '$.id') = ?", m.id).toArray()
        .length > 0;
    if (seen) return;
    this.append({ type: "message", ...m });
    const key = `inbox:${Date.now().toString().padStart(15, "0")}:${crypto.randomUUID()}`;
    this.kv.put(key, m);
    this.beat();
    await this.deliver(key, m);
  }

  async deliver(key: string, m: Msg) {
    if (this.delivering.has(key)) return;
    this.delivering.add(key);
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
      await this.fail(String(error));
    } finally {
      this.kv.delete(key);
      this.delivering.delete(key);
    }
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
