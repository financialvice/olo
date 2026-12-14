import { AsyncLocalStorage } from "node:async_hooks";

import { DurableObject } from "cloudflare:workers";
import { Cause as EffectCause, Deferred, Effect, Equal, Exit, Fiber, Option, Schema, Semaphore } from "effect";

import { findEvent, summary } from "../reylo/dist/queries.ts";
import { Agy } from "./agy.ts";
import { Conflict, Invalid, Missing, ThreadSummary } from "./api.ts";
import type { Agent, AgentPatch, Cred, Event, EventQuery, Msg, NewThread } from "./api.ts";
import { Claude } from "./claude.ts";
import { Codex } from "./codex.ts";
import { activity, Journal, maxRowBytes } from "./events.ts";
import { HarnessError, harnessFailure } from "./harness.ts";
import type { Io, Spec } from "./harness.ts";
import { busyHost, hostSettings, isBusy, LOST, OFFLINE } from "./host.ts";
import type { Notice } from "./host.ts";
import { log, report } from "./observability.ts";
import { attempt, scoped, sha256, transient, uuid } from "./util.ts";
import { EXITED, OVERSIZE, tooLarge } from "./wire.ts";

const harnesses = { claude: Claude, codex: Codex, agy: Agy };
type AnyHarness = Claude | Codex | Agy;
interface Conn {
  write: (data: string) => void;
  close: () => void | Promise<void>;
}
interface Cause {
  k: string;
  n: number;
  w: number;
  line?: number;
}
type Item = Pick<Msg, "priority"> & { id: string; key: string; sent?: number };
interface Config extends Pick<ThreadSummary, "id" | "host" | "cwd" | "account" | "status"> {
  agent: Agent;
  purpose: "thread" | "probe";
  user: string;
}

const TICK_MS = 60_000;
const BEAT_MS = 5000;
const Json = Schema.fromJsonString(Schema.Json);
const parseLine = Schema.decodeUnknownOption(Json);
const parseJson = Schema.decodeUnknownSync(Json);
const prompt = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Struct({ text: Schema.String })));
const cause = new AsyncLocalStorage<Cause>();
const caused = () => {
  const c = cause.getStore();
  if (c === undefined) return crypto.randomUUID();
  c.n += 1;
  return `${c.k}:${c.n}`;
};
const asConflict = ({ message }: HarnessError) => new Conflict({ error: message });
const clean = (error: string) => error.replace(/^(?:Error|Conflict|Missing|HarnessError): /u, "");
const validateSize = (payload: unknown, settings = false) => {
  const text = JSON.stringify(payload);
  if (settings && text.length * 2 > maxRowBytes) {
    throw new Invalid({ error: "Thread settings exceed the storage limit." });
  }
  if (new TextEncoder().encode(text).byteLength > maxRowBytes) {
    throw new Invalid({ error: "Thread payload exceeds 7.5 MB. Send large inputs as files." });
  }
};

export class Thread extends DurableObject {
  sql = this.ctx.storage.sql;
  kv = this.ctx.storage.kv;
  journal = new Journal(this.ctx.storage);
  publishing = Semaphore.makeUnsafe(1);
  h: AnyHarness | undefined;
  conn: Conn | undefined;
  connecting: Fiber.Fiber<void, unknown> | undefined;
  gen = 0;
  input = Semaphore.makeUnsafe(1);
  outbox = Semaphore.makeUnsafe(1);
  lifecycle = Semaphore.makeUnsafe(1);
  readonly inbox = new Map(this.kv.list<Item>({ prefix: "inbox:" }));
  posted = new Set<string>();
  io: Io = {
    write: (m) =>
      Effect.try({
        try: () => this.write(`${JSON.stringify(m)}\n`),
        catch: (err) => new HarnessError({ message: String(err) }),
      }),
    emit: (e) => {
      if (e.type === "turn.completed") {
        const messages = this.kv.get<Array<string>>("turnMessages");
        if (this.append(messages ? { ...e, messages } : e) !== null && messages) this.kv.delete("turnMessages");
      } else this.append(e);
    },
    get: (key) => this.kv.get<string>(`h:${key}`),
    inFlight: () =>
      this.inbox
        .values()
        .filter((m) => m.sent !== undefined)
        .map((m) => m.key)
        .toArray(),
    ack: (key, error, native) => {
      if ((key === undefined || key === null) && !native) return;
      const sent = this.inbox.entries().find(([, m]) => m.key === key);
      const id = sent?.[1].id ?? native?.id;
      if (id === undefined) return;
      if (sent) {
        this.dequeue(sent[0]);
      } else if (native && (cause.getStore()?.line ?? 0) >= this.cursor) {
        this.append({ type: "message", ...native });
      } else {
        return;
      }
      if (error !== undefined) {
        this.append({ type: "thread.error", message: error, messages: [id] });
        return;
      }
      this.kv.put("turnMessages", [...(this.kv.get<Array<string>>("turnMessages") ?? []), id]);
      this.h?.begin();
    },
    set: (key, value) => {
      if (key === "turn") this.mark(value);
      if (value === undefined) this.kv.delete(`h:${key}`);
      else this.kv.put(`h:${key}`, value);
    },
    models: (models) => {
      this.ctx.waitUntil(this.owner.models(models));
    },
  };

  constructor(ctx: DurableObjectState, env: Cloudflare.Env) {
    super(ctx, env);
    const config = this.kv.get<Config>("config");
    if (config?.status === "active") {
      if (config.purpose !== "probe") {
        ctx.waitUntil(this.publish(this.kv.get("published") === undefined ? 0 : undefined));
      }
      this.wake();
    }
  }

  private store(k: string, item: Item) {
    this.kv.put(k, item);
    this.inbox.set(k, item);
  }

  private dequeue(k: string) {
    this.kv.delete(k);
    this.inbox.delete(k);
    this.posted.delete(k);
  }

  get busy() {
    return this.inbox.size > 0 || this.io.get("turn") !== undefined;
  }

  wake() {
    if (this.inbox.size) this.deliver();
    else if (this.io.get("turn") !== undefined && !this.conn) this.ctx.waitUntil(this.warm());
  }

  get config() {
    const c = this.kv.get<Config>("config");
    if (!c) throw new Missing({ error: "thread not found" });
    return c;
  }

  active() {
    const { config } = this;
    if (config.status === "ended") throw new Conflict({ error: "thread ended" });
    return config;
  }

  get epoch() {
    return this.kv.get<number>("epoch") ?? 0;
  }

  mark(turn?: string) {
    const line = cause.getStore()?.line;
    const was = this.kv.get("h:turn") !== undefined;
    if (was !== (turn !== undefined)) this.ctx.waitUntil(this.host.turn(this.config.id, turn !== undefined));
    if (turn !== undefined && !was) this.kv.put("turnFrom", line ?? this.cursor);
    if (turn === undefined && was) {
      if (line !== undefined) this.commitLine(line);
      this.ctx.waitUntil(this.host.trim(this.config.id, this.cursor));
    }
  }

  get host() {
    const { user, host } = this.config;
    return this.ctx.exports.Host.getByName(scoped(user, host));
  }

  get owner() {
    const { user, account } = this.config;
    return this.ctx.exports.Account.getByName(scoped(user, account));
  }

  codexLogin = Effect.fn("Thread.codexLogin")({ self: this }, function* login(previousAccount?: string | null) {
    const previous = previousAccount === undefined ? undefined : this.io.get("revision");
    const result = yield* Effect.tryPromise({
      try: async () => await this.owner.grant(previous, previousAccount ?? undefined),
      catch: () => new HarnessError({ message: "Codex account unavailable. Try again." }),
    });
    if (result.error !== undefined) return yield* harnessFailure(result.error);
    this.io.set("revision", result.revision);
    return { accessToken: result.accessToken, chatgptAccountId: result.chatgptAccountId, chatgptPlanType: null };
  });

  harness(cwd?: string) {
    const { agent } = this.config;
    if (cwd !== undefined || !this.h) this.h = new harnesses[agent.harness](agent, this.io, cwd, this.codexLogin);
    return this.h;
  }

  append(e: Event, key = caused()) {
    const { type, ...data } = e;
    const seq = this.journal.append({ key, t: Date.now(), thread: "", type, data: JSON.stringify(data) });
    if (seq === undefined) return null;
    if (type !== "agent.output" && type !== "agent.stdout") this.logEvent(e, seq);
    if (type === "turn.completed") this.ctx.waitUntil(this.host.touch(true));
    if (activity.has(type) && this.config.purpose !== "probe") this.ctx.waitUntil(this.publish(seq));
    if (type === "turn.started" || type === "turn.completed" || type === "thread.error") this.advance(key);
    return seq;
  }

  private logEvent(e: Event, seq: number) {
    const { type } = e;
    const { id, host, agent } = this.config;
    const fields = { thread: id, host, harness: agent.harness, seq };
    if (e.type === "turn.completed") {
      const { input, output, cache_read, cache_write } = e.tokens ?? {};
      log(e.error === null ? "info" : "error", type, {
        ...fields,
        duration_ms: e.duration_ms,
        ttft_ms: e.ttft_ms,
        cost_usd: e.cost_usd,
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
      });
    } else if (e.type === "agent.ready") {
      log("info", type, { ...fields, model: e.model, startup_ms: e.startup_ms, resumed: e.resumed });
    } else if (("error" in e && e.error !== null) || type === "thread.error") log("error", type, fields);
    else if ("ms" in e) log("info", type, { ...fields, duration_ms: e.ms });
    else log(type === "message" || type === "thread.idle" ? "debug" : "info", type, fields);
  }

  private advance(key: string) {
    if (this.inbox.size) {
      if (this.conn) this.deliver();
    } else if (this.io.get("turn") === undefined) this.append({ type: "thread.idle" }, `idle:${key}`);
  }

  private async publish(seq?: number) {
    if (seq !== undefined) {
      this.kv.put("pending", seq);
      await this.ctx.storage.setAlarm(Date.now() + BEAT_MS);
    }
    const copy = Effect.promise(async () => {
      if (this.kv.get("pending") === undefined) return false;
      const { user, id } = this.config;
      const after = this.kv.get<number>("published") ?? 0;
      const { events, next, more } = this.journal.read({ after }, [...activity], id);
      await this.ctx.exports.User.getByName(user).publish(ThreadSummary.make(this.info()), events);
      this.kv.put("published", next);
      if (more || (this.kv.get<number>("pending") ?? 0) > next) return true;
      this.kv.delete("pending");
      return false;
    });
    await copy.pipe(Effect.repeat({ while: Boolean }), Semaphore.withPermit(this.publishing), Effect.runPromise);
  }

  private async exclusive<A>(run: () => Promise<A>) {
    return await Effect.runPromise(this.lifecycle.withPermit(Effect.promise(run)));
  }

  private async detachPending() {
    const pending = this.kv.get<{ key: string; id: string }>("detach");
    if (!pending) return;
    await this.ctx.exports.Host.getByName(pending.key).unregister(pending.id);
    this.kv.delete("detach");
  }

  async create(
    b: NewThread & { id: string; account: string },
    user: string,
    purpose: Config["purpose"],
    managed?: { id: string; origin: string }
  ) {
    return await this.exclusive(async () => {
      const initial = b.input === undefined ? b : { ...b, input: await sha256(b.input) };
      validateSize(initial, true);
      if (b.input !== undefined) validateSize(b);
      const { id, agent, account } = b;
      if (this.kv.get("config") !== undefined) {
        const { host, cwd } = this.active();
        if (!Equal.equals(initial, this.kv.get("initial"))) {
          throw new Conflict({ error: "thread ID already used for a different request" });
        }
        return { id, host, cwd };
      }
      const host = b.host ?? managed?.id;
      if (host === undefined) throw new Error("missing host");
      if (purpose === "thread") {
        await this.ctx.exports.Account.getByName(scoped(user, account)).requireHarness(account, agent.harness);
      }
      const options = managed && (await hostSettings(this.ctx.exports, user, managed.origin, host, b, true));
      const key = scoped(user, host);
      await this.detachPending();
      this.kv.put("detach", { key, id });
      await this.ctx.storage.setAlarm(Date.now() + BEAT_MS);
      await this.ctx.exports.Host.getByName(key).register(id, options && { id: host, options });
      const cwd = b.cwd ?? (managed ? "." : `threads/${id}`);
      this.kv.put("initial", initial);
      this.kv.put("config", { id, host, cwd, agent, account, status: "active", purpose, user } satisfies Config);
      this.kv.delete("detach");
      this.append({ type: "thread.created", id, host, cwd, agent, account });
      if (b.input !== undefined) await this.enqueue({ text: b.input });
      await this.publish();
      return { id, host, cwd };
    });
  }

  info() {
    const { id, host, cwd, agent, account, status } = this.config;
    const connected = this.conn !== undefined;
    const latest = summary.runSync(this.sql);
    if (!latest) throw new Error("Thread has no creation event");
    return {
      id,
      host,
      cwd,
      agent,
      account,
      status,
      running: this.busy,
      connected,
      waiting: this.kv.get("waiting") === true,
      ...latest,
      created: latest.created ?? latest.updated,
      version: this.env.VERSION.id,
    };
  }

  waitForHost(delay = TICK_MS) {
    if (this.kv.get("waiting") !== true) this.append({ type: "host.disconnected" });
    this.kv.put("waiting", true);
    this.ctx.waitUntil(this.ctx.storage.setAlarm(Date.now() + delay));
  }

  async warm() {
    if (this.connecting) return Exit.isSuccess(await Effect.runPromise(Fiber.await(this.connecting)));
    if (this.conn) return true;
    if (this.config.status === "ended") return false;
    const gen = ++this.gen;
    const fiber = Effect.runFork(this.spawn(gen));
    this.connecting = fiber;
    const result = await Effect.runPromise(Fiber.await(fiber));
    if (this.connecting === fiber) this.connecting = undefined;
    if (gen !== this.gen) return false;
    if (Exit.isSuccess(result)) return true;
    const error = EffectCause.squash(result.cause);
    if (transient(error)) this.waitForHost(BEAT_MS);
    else if (String(error).includes(OFFLINE)) this.waitForHost();
    else await this.fail(String(error));
    return false;
  }

  async fail(error: string) {
    if (!this.busy) this.append({ type: "thread.error", message: clean(error) });
    await this.shutdown(clean(error));
  }

  spawn = Effect.fn("Thread.spawn")({ self: this }, function* spawn(gen: number) {
    const { id, user, agent, cwd: path } = this.active();
    const ws = this.host;
    const key = scoped(user, id);
    const t = Date.now();
    const up = attempt(async () => await ws.up(key, agent.harness));
    const dirs = yield* up;
    this.append({ type: "host.ready", ms: Date.now() - t });
    this.posted.clear();
    const cwd = path.startsWith("/") ? path : `${dirs.cwd}/${path}`;
    const h = this.harness(cwd);
    const home = `${dirs.home}/${id}`;
    const spec: Spec = h.cmd(home);
    const cred: Pick<Cred, "env" | "files"> =
      agent.harness === "codex" ? {} : yield* attempt(async () => await this.owner.account);
    yield* attempt(async () => await ws.files(home, { ...cred.files, ...spec.files }));
    const opts = { env: { ...cred.env, ...spec.env, HOME: home }, cwd };
    const serve = attempt(async () => await ws.serve(id, spec.cmd, opts));
    let fresh = yield* serve;
    if (!fresh && this.kv.get("ready") !== true) {
      yield* attempt(async () => await ws.stop(id, key));
      yield* up;
      fresh = yield* serve;
    }
    if (fresh) {
      this.kv.put("epoch", this.epoch + 1);
      this.kv.put("cursor", 0);
      this.kv.delete("ready");
    }
    const turn = this.kv.get("h:turn") !== undefined;
    const from = fresh ? 0 : Math.min(turn ? (this.kv.get<number>("turnFrom") ?? 0) : this.cursor, this.cursor);
    const source = { k: `${this.epoch}:spawn`, n: 0, w: 0 };
    cause.run(source, () => h.recover(fresh));
    const { conn, synced } = yield* attempt(async () => await this.dial(gen, id, from));
    this.conn = conn;
    if (!(yield* synced.pipe(Effect.timeout("60 seconds")))) yield* harnessFailure(OFFLINE);
    yield* attempt(
      async (signal) => await cause.run(source, async () => await Effect.runPromise(h.start(fresh), { signal }))
    );
    if (this.kv.get("waiting") === true) this.append({ type: "host.reconnected" });
    this.kv.delete("waiting");
    yield* attempt(async () => await ws.touch());
    this.kv.put("ready", true);
  });

  get cursor() {
    return this.kv.get<number>("cursor") ?? 0;
  }

  commitLine(line: number) {
    if (line >= this.cursor) this.kv.put("cursor", line + 1);
  }

  async dial(gen: number, id: string, from: number) {
    const headers = { upgrade: "websocket" };
    const r = await this.host.fetch(new Request(`http://olo/proc/${id}?from=${from}`, { headers }));
    const socket = r.webSocket;
    if (!socket) throw new Error(`harness socket: ${r.status} ${await r.text()}`);
    socket.accept();
    const synced = Deferred.makeUnsafe<boolean>();
    const serial = (task: () => Promise<void>) =>
      this.ctx.waitUntil(Effect.promise(task).pipe(Semaphore.withPermit(this.input), Effect.runPromise));
    let line = from;
    socket.addEventListener("message", (e) => {
      const data = String(e.data);
      const i = line;
      if (data !== "") line += 1;
      serial(async () => {
        if (data === "") Deferred.doneUnsafe(synced, Effect.succeed(true));
        else await this.consume(gen, data, i);
      });
    });
    const lost = (code?: number) => {
      Deferred.doneUnsafe(synced, Effect.succeed(false));
      if (gen !== this.gen) return;
      this.h?.disconnect();
      if (code === EXITED || code === OVERSIZE) {
        serial(async () => {
          if (gen === this.gen) await this.shutdown(code === EXITED ? "harness exited" : tooLarge);
        });
        return;
      }
      this.conn = undefined;
      if (this.h?.running === true) this.ctx.waitUntil(this.warm());
    };
    socket.addEventListener("close", (e) => lost(e.code));
    socket.addEventListener("error", () => lost());
    return {
      conn: { write: (d: string) => socket.send(d), close: () => socket.close() },
      synced: Deferred.await(synced),
    };
  }

  async consume(gen: number, data: string, line: number) {
    if (gen !== this.gen) return;
    await cause.run({ k: `${this.epoch}:${line}`, n: 0, w: 0, line }, async () => await this.line(data));
    if (gen === this.gen) this.commitLine(line);
  }

  write(d: string) {
    if (!this.conn) throw new Error("harness not running");
    const c = cause.getStore();
    if (c !== undefined) c.w += 1;
    this.conn.write(JSON.stringify({ k: c === undefined ? undefined : `${c.k}#${c.w}`, d }));
  }

  async line(l: string) {
    const raw = parseLine(l);
    if (Option.isNone(raw)) {
      this.append({ type: "agent.stdout", line: l.slice(0, 2000) });
      return;
    }
    try {
      await Effect.runPromise(this.harness().line(raw.value));
    } catch (error) {
      this.append({ type: "thread.error", message: clean(String(error)) });
    }
  }

  async notice(kind: Notice) {
    if (this.config.status === "ended") return;
    if (kind === "lost") {
      await this.shutdown(LOST);
      return;
    }
    if (kind === "disconnected") this.waitForHost();
    else if (this.kv.get("waiting") === true) {
      this.kv.delete("waiting");
      this.append({ type: "host.reconnected" });
      this.wake();
      if (!this.busy) this.ctx.waitUntil(this.warm());
    }
  }

  override async fetch(_request: Request) {
    if (this.active().agent.harness !== "codex") {
      return Response.json({ error: "Thread requires Codex" }, { status: 409 });
    }
    if (!(await this.warm()) || !this.h || !("attach" in this.h)) {
      return Response.json({ error: "Codex failed to start. Check thread events." }, { status: 409 });
    }
    return this.h.attach();
  }

  async message(m: Msg) {
    return await this.exclusive(async () => await this.enqueue(m));
  }

  private async enqueue(m: Msg) {
    const id = m.id ?? crypto.randomUUID();
    validateSize({ ...m, id });
    const key = /^[\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12}$/iu.test(id) ? id : uuid(await sha256(id));
    this.active();
    const seq = this.append({ type: "message", ...m, id }, `msg:${id}`);
    if (seq === null) {
      const prior = findEvent.runSync(this.sql, { key: `msg:${id}` });
      if (!prior || !Equal.equals(parseJson(prior.data), { ...m, id })) {
        throw new Conflict({ error: "message ID already used for a different request" });
      }
      return { id };
    }
    const deliver = m.priority !== "later" || !this.busy;
    this.store(`inbox:${String(seq).padStart(16, "0")}`, { id, key, priority: m.priority });
    if (deliver) this.deliver();
    return { id };
  }

  deliver() {
    const deliver = attempt(async () => await this.flush()).pipe(
      Effect.catchEager((failure) => {
        this.posted.clear();
        return this.conn
          ? Effect.promise(async () => await this.fail(String(failure)))
          : Effect.sync(() => this.waitForHost());
      }),
      Semaphore.withPermit(this.outbox)
    );
    this.ctx.waitUntil(Effect.runPromise(deliver));
  }

  private next(busy = false) {
    const { epoch } = this;
    const waiting = () => this.inbox.entries().filter(([k]) => !this.posted.has(k));
    return (
      waiting().find(([, m]) => m.sent === epoch) ??
      waiting().find(([, m]) => m.priority === "now") ??
      waiting().find(([, m]) => !busy || m.priority !== "later")
    );
  }

  async flush() {
    if (!this.inbox.size || !(await this.warm()) || !this.conn) return;
    const h = this.harness();
    const { epoch } = this;
    const busy = h.running || this.posted.size > 0;
    const next = this.next(busy);
    if (!next) return;
    const [k, m] = next;
    if (m.sent !== epoch && busy && m.priority === "now") {
      if (h.running) await Effect.runPromise(h.stop());
      return;
    }
    this.posted.add(k);
    if (m.sent !== undefined && m.sent !== epoch && !h.dedupes) {
      this.io.ack(m.key, "Harness restarted before confirming delivery");
    } else {
      const event = findEvent.runSync(this.sql, { key: `msg:${m.id}` });
      if (!event) throw new Error("Message missing from journal");
      const { text } = prompt(event.data);
      this.store(k, { ...m, sent: epoch });
      await cause.run(
        { k: `${epoch}:msg:${m.id}`, n: 0, w: 0 },
        async () => await Effect.runPromise(h.send({ text, key: m.key }))
      );
    }
    this.deliver();
  }

  async update(patch: AgentPatch) {
    if (this.connecting) await this.warm();
    return await this.exclusive(async () => {
      const t = Date.now();
      const config = this.active();
      const agent = { ...config.agent, ...patch };
      validateSize({ ...config, agent }, true);
      if (Equal.equals(config.agent, agent)) return { agent, ms: 0 };
      if (!this.conn || !this.h) {
        if (this.io.get("turn") !== undefined) throw new Conflict({ error: "Waiting to reconnect" });
        this.kv.delete("ready");
      } else if (agent.harness === "agy" && !Equal.equals(agent.mcp, config.agent.mcp)) {
        if (this.busy) throw new Conflict({ error: "Change Antigravity MCP servers between turns" });
        await this.shutdown("restart");
      } else {
        await Effect.runPromise(this.h.apply(agent).pipe(Effect.mapError(asConflict)));
        this.h.agent = agent;
      }
      this.kv.put("config", { ...config, agent });
      const ms = Date.now() - t;
      this.append({ type: "agent.updated", agent, ms });
      return { agent, ms };
    });
  }

  async restart(account?: string) {
    return await this.exclusive(async () => {
      const config = this.active();
      if (account !== undefined) {
        await this.ctx.exports.Account.getByName(scoped(config.user, account)).requireHarness(
          account,
          config.agent.harness
        );
      }
      if (account !== undefined && account !== config.account) {
        this.kv.put("config", { ...config, account });
        this.append({ type: "agent.updated", agent: config.agent, account, ms: 0 });
      }
      await this.shutdown("restart");
      if (!this.inbox.size) this.ctx.waitUntil(this.warm());
      return { ok: true };
    });
  }

  async interrupt() {
    return await this.exclusive(async () => {
      this.active();
      if (this.h?.running === true) await Effect.runPromise(this.h.stop().pipe(Effect.mapError(asConflict)));
      else if (this.busy) return await this.shutdown("interrupted");
      return { ok: true };
    });
  }

  async close(reason?: "idle") {
    return reason ? await this.shutdown(reason) : await this.exclusive(async () => await this.shutdown("closed"));
  }

  private cancel(reason: string) {
    const running = this.io.get("turn") !== undefined;
    if (running) this.harness().complete({ error: reason });
    if (reason === "restart") return;
    const all = reason !== "interrupted" && reason !== LOST;
    const canceled = this.inbox
      .entries()
      .filter(([, m]) => all || m.sent !== undefined)
      .toArray();
    if (reason === "interrupted" && !canceled.length && !running) {
      const pending = this.next();
      if (pending) canceled.push(pending);
    }
    if (!canceled.length) return;
    for (const [key] of canceled) this.dequeue(key);
    this.append({ type: "thread.error", message: reason, messages: canceled.map(([, m]) => m.id) });
  }

  private async shutdown(reason: string) {
    if (reason === "idle" && this.inUse()) throw busyHost;
    this.active();
    this.kv.delete("ready");
    this.kv.delete("waiting");
    this.gen++;
    const { connecting } = this;
    this.connecting = undefined;
    if (connecting) await Effect.runPromise(Fiber.interrupt(connecting));
    const { conn } = this;
    this.conn = undefined;
    if (conn) this.append({ type: "agent.exited", reason });
    this.h?.disconnect();
    this.cancel(reason);
    this.posted.clear();
    const { id, user } = this.config;
    try {
      await conn?.close();
    } catch (error) {
      report("agent.close_failed", error, { thread: id });
    }
    await this.host
      .stop(id, scoped(user, id))
      .catch((error: unknown) => report("host.stop_failed", error, { thread: id }));
    if (this.inbox.size) this.deliver();
    return { ok: true };
  }

  async events(query: EventQuery) {
    return await this.journal.poll(query, this.config.id, () => this.config.status === "ended");
  }

  async end() {
    return await this.exclusive(async () => {
      if (this.config.status === "active") {
        await this.shutdown("ended");
        const { user, host, id } = this.config;
        this.kv.put("detach", { key: scoped(user, host), id });
        this.kv.put("config", { ...this.config, status: "ended" });
        this.append({ type: "thread.ended" });
      }
      await this.publish();
      try {
        await this.detachPending();
        await this.ctx.storage.deleteAlarm();
        if (this.config.purpose === "probe") await this.ctx.storage.deleteAll();
      } catch (error) {
        if (!isBusy(error)) throw error;
        await this.ctx.storage.setAlarm(Date.now() + BEAT_MS);
      }
      return { ok: true };
    });
  }

  inUse() {
    return this.busy || !!this.connecting || !!(this.h && "peer" in this.h && this.h.peer);
  }
  async alarm() {
    if (this.kv.get("config") === undefined) return await this.exclusive(async () => await this.detachPending());
    if (this.config.status === "ended") {
      await this.end();
      return;
    }
    await this.publish();
    this.wake();
    if (this.busy) await this.ctx.storage.setAlarm(Date.now() + (this.kv.get("waiting") === true ? TICK_MS : BEAT_MS));
  }
}
