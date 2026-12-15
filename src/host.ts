import { DurableObject, WorkerEntrypoint, env as bindings } from "cloudflare:workers";
import { Deferred, Duration, Effect, Latch, Schedule, Schema } from "effect";
import type { Exit, Types } from "effect";

import script from "../agent/dist/agent.txt";
import { Conflict, DEFAULT_IDLE, HarnessName, Missing, Reference } from "./api.ts";
import type { Environment, Exec, Kind, NewHost } from "./api.ts";
import { bucket, cloudflare, connectFirst } from "./cloud/cloudflare.ts";
import type { Machine } from "./cloud/cloudflare.ts";
import { bootstrap, compute } from "./cloud/compute.ts";
import { checkpoint, restore, snapshot } from "./cloud/storage.ts";
import type { Snapshot } from "./cloud/storage.ts";
import { log, report } from "./observability.ts";
import { attempt, scoped, sha256, write } from "./util.ts";
import { CliStart, FromAgent, PING_MS, VERSION } from "./wire.ts";
import type { ToAgent } from "./wire.ts";

type Shutdown = "pause" | "destroy" | "lost";
export type Notice = "disconnected" | "reconnected" | "lost";
type Spawn = Pick<Extract<ToAgent, { t: "serve" }>, "cwd" | "env">;
type Dirs = Extract<FromAgent, { t: "hello" }>;
interface Reply {
  code: number;
  out: string;
}

interface Receipt {
  hash: string;
  result?: Reply;
}

const TICK_MS = 60_000;
export const busyHost = new Conflict({ error: "host busy" });
export const unknownResult = new Conflict({ error: "Command result unavailable. Check its effects before retrying." });
export const isBusy = Schema.is(Schema.Struct({ error: Schema.Literal(busyHost.error) }));
const OFFLINE_MS = 60_000;
export const LOST = "host lost during execution";
export const OFFLINE = "host is offline";
const AGENT_HOST = "olo.internal";
export interface Runtime {
  user: string;
  origin: string;
}
export interface Settings extends Environment, Runtime {
  managed: boolean;
  path: string;
  environment?: string;
}
export const hostSettings = async (
  objects: Cloudflare.Exports,
  user: string,
  origin: string,
  id: string,
  { from, environment, path = `scratch/${id}`, idleTimeout }: typeof NewHost.Type,
  managed = false
) => {
  if (user !== bindings.OWNER && !(await objects.User.getByName(user).provider("cloudflare"))) throw connectFirst();
  let settings: Environment & { environment?: string } = {};
  if (from !== undefined) settings = await objects.Host.getByName(scoped(user, from)).fork(path);
  else if (environment !== undefined) settings = await objects.User.getByName(user).resolveEnvironment(environment);
  return {
    ...settings,
    user,
    origin,
    managed,
    path,
    idleTimeout: idleTimeout ?? settings.idleTimeout ?? DEFAULT_IDLE,
  } satisfies Settings;
};

const WATCHDOG = 300_000;
const cliSession = Schema.decodeUnknownSync(
  Schema.Struct({ user: Schema.String, account: Reference, harness: HarnessName })
);
const start = Schema.decodeUnknownSync(Schema.fromJsonString(CliStart));
const parse = Schema.decodeUnknownSync(Schema.fromJsonString(FromAgent));

const agentScript = async (req: Request) => {
  const etag = `"${await sha256(script)}"`;
  const headers = { etag, "content-type": "text/javascript", "cache-control": "private, no-cache" };
  const current = req.headers
    .get("if-none-match")
    ?.split(",")
    .some((tag) => [etag, `W/${etag}`, "*"].includes(tag.trim()));
  return current === true ? new Response(null, { status: 304, headers }) : new Response(script, { headers });
};

export class Host extends DurableObject {
  kv = this.ctx.storage.kv;
  booting: Promise<void> | undefined;
  ready = Latch.makeUnsafe();
  replies = new Map<string, Deferred.Deferred<Reply>>();
  executing = 0;
  bridges = new Map<string, WebSocket>();
  watching = false;

  terminal = new Set<string>();
  sleeping?: Promise<void>;
  snapshot?: Snapshot;
  saving?: Promise<Exit.Exit<void, unknown>>;
  get settings() {
    return this.kv.get<Settings>("settings");
  }
  get sandbox() {
    return this.kv.get<string>("sandbox");
  }
  get running() {
    return this.external ? this.sandbox !== undefined : this.box.running;
  }
  get runtime() {
    return this.settings ?? this.kv.get<Runtime>("runtime");
  }
  get external() {
    const p = this.settings?.compute ?? "cloudflare";
    return p === "cloudflare" && this.runtime?.user === this.env.OWNER ? undefined : p;
  }
  get index() {
    return this.ctx.exports.User.getByName(this.runtime?.user ?? "");
  }
  async provider() {
    const p = this.external;
    const key = p && (await this.index.provider(p));
    if (p === "cloudflare") return cloudflare(key);
    if (key === undefined || p === undefined) throw new Missing({ error: "provider key not found" });
    return compute(p, key);
  }

  get container() {
    return this.kv.get<Kind>("kind") !== "remote";
  }

  get box() {
    const c = this.ctx.container;
    if (!c) throw new Error("host has no container");
    return c;
  }

  get socket() {
    return this.ctx.getWebSockets().find((socket) => {
      if (socket.readyState !== WebSocket.OPEN) return false;
      const ping = this.ctx.getWebSocketAutoResponseTimestamp(socket);
      if (!ping || Date.now() - ping.getTime() <= PING_MS * 4) return true;
      socket.close(4008, "heartbeat timeout");
      return false;
    });
  }

  async machine(method: string, init?: Machine) {
    const c = this.box;
    if (method === "DELETE") {
      if (c.running) await c.destroy();
      return false;
    }
    if (init && !c.running) {
      c.start({
        image: c.images[init.image ?? "base"],
        entrypoint: ["bash", "-ec", init.command],
        instance: "standard-2",
        enableInternet: true,
      });
    }
    if ((init || method === "PATCH") && c.running) await c.setInactivityTimeout(WATCHDOG);
    return c.running;
  }

  async pair() {
    this.exists();
    if (this.container) throw new Conflict({ error: "cannot pair a cloud host" });
    const key = await this.pairKey();
    this.socket?.close(4001, "unpaired");
    this.drop();
    return { key };
  }

  private async pairKey() {
    const key = `${this.ctx.id.toString()}.${crypto.randomUUID()}`;
    this.kv.put("pair", await sha256(key));
    return key;
  }

  prewarm() {
    return this.env.VERSION.id;
  }

  async register(id: string, managed?: { id: string; options: Settings }) {
    if (this.sleeping) throw busyHost;
    const info =
      managed && this.init(managed.id, scoped(managed.options.user, managed.id), "container", managed.options);
    this.exists();
    this.kv.put(`thread:${id}`, true);
    if (info) await this.index.index(info);
  }

  private attached(ending?: string) {
    return [...this.kv.list({ prefix: "thread:", limit: 2 })].some(([k]) => k.slice(7) !== ending);
  }

  async unregister(id: string) {
    if (this.settings?.managed === true && !this.attached(id)) await this.destroy(id);
    else this.kv.delete(`thread:${id}`);
  }

  init(id: string, name: string, kind: Kind, settings?: Settings | Runtime) {
    this.kv.put("id", id);
    this.kv.put("name", name);
    this.kv.put("kind", kind);
    if (settings) this.kv.put("path" in settings ? "settings" : "runtime", settings);
    return this.info();
  }

  exists() {
    const id = this.kv.get<string>("id");
    if (id === undefined) throw new Missing({ error: "host not found" });
    return id;
  }

  async update(idleTimeout?: string, replacement?: Environment & { environment?: string }) {
    this.exists();
    const current = this.settings;
    if (!current) throw new Conflict({ error: "remote hosts manage their own environment" });
    if (replacement && (this.running || this.booting || this.sleeping)) {
      throw new Conflict({ error: "pause before switching environments" });
    }
    const { user, path, origin, managed } = current;
    const next = replacement ? { ...replacement, user, path, origin, managed } : current;
    this.kv.put("settings", { ...next, idleTimeout: idleTimeout ?? next.idleTimeout });
    this.kv.delete("idleAt");
    await this.touch();
    const info = this.info();
    if (!info.running) await this.index.index(info);
    return info;
  }

  get policy() {
    const { settings } = this;
    if (!settings) return { managed: false };
    const { path, managed, idleTimeout = DEFAULT_IDLE, environment, image } = settings;
    return {
      path,
      managed,
      compute: settings.compute ?? "cloudflare",
      idleTimeout,
      ...(environment !== undefined && { environment }),
      ...(image !== undefined && { image }),
    };
  }
  info() {
    const id = this.exists();
    const kind = this.kv.get<Kind>("kind") ?? "container";
    const dirs = this.kv.get<Dirs>("dirs");
    const connected = dirs !== undefined && this.socket !== undefined;
    const running = kind === "container" ? this.running : connected;
    const paused = kind === "container" && !running && this.kv.get("stopped") === true;
    return {
      id,
      kind,
      ...this.policy,
      idleAt: running && !this.held && !this.active ? (this.kv.get<number>("idleAt") ?? null) : null,
      running,
      connected,
      paused,
      cwd: dirs?.cwd ?? null,
      hostname: dirs?.hostname ?? null,
      platform: dirs?.platform ?? null,
      arch: dirs?.arch ?? null,
      version: this.env.VERSION.id,
    };
  }

  get active() {
    return [...this.kv.list({ prefix: "active:", limit: 1 })].length > 0;
  }
  turn(thread: string, running: boolean) {
    if (running) this.kv.put(`active:${thread}`, true);
    else this.kv.delete(`active:${thread}`);
  }
  get held() {
    return !!this.booting || this.executing > 0 || this.terminal.size > 0 || this.replies.size > 0 || !!this.saving;
  }
  async touch(save = false) {
    if (!this.container || !this.running) return;
    const timeout = this.settings?.idleTimeout ?? DEFAULT_IDLE;
    if (timeout !== "infinity") {
      const ms = Duration.toMillis(Schema.decodeUnknownSync(Schema.DurationFromString)(timeout));
      this.kv.put("idleAt", Date.now() + ms);
    }
    if (save) await this.autosave();
    await this.arm();
  }

  async autosave() {
    if (this.saving || this.replies.size > 0) return this.kv.put("dirty", true);
    try {
      await this.checkpoint();
    } catch (error) {
      this.kv.put("dirty", true);
      report("host.save_failed", error, { host: this.exists() });
    }
  }

  async up(thread?: string, harness?: string) {
    if (this.sleeping) {
      await this.sleeping.catch((error: unknown) => {
        if (!isBusy(error)) throw error;
      });
    }
    this.exists();
    if (thread !== undefined) this.kv.put(`live:${thread}`, true);
    if (!this.socket && !this.booting && (!this.container || this.running || this.kv.get("offline") !== undefined)) {
      if (!this.container || thread !== undefined) throw new Conflict({ error: OFFLINE });
      await this.waitForAgent();
    }
    if (this.container) {
      if (!this.running && !this.booting) {
        this.booting = this.start();
      }
      await this.booting;
      await this.touch();
    }
    const dirs = await this.online();
    if (harness !== undefined && dirs.missing?.includes(harness) === true) {
      const r = await this.request({ t: "install", id: crypto.randomUUID(), name: harness });
      if (r.code !== 0) throw new Conflict({ error: `Could not install ${harness}: ${r.out.slice(-320)}` });
    }
    return dirs;
  }

  async start() {
    try {
      await this.boot();
    } catch (error) {
      await this.release();
      throw error;
    } finally {
      this.booting = undefined;
    }
  }
  async waitForAgent() {
    this.ready.closeUnsafe();
    await this.ready.await.pipe(
      Effect.timeout("120 seconds"),
      Effect.mapError(
        () =>
          new Conflict({
            error: "Host agent did not connect within 120 seconds. Check startup and WebSocket access.",
          })
      ),
      Effect.runPromise
    );
  }
  async online() {
    if (!this.socket || this.kv.get("dirs") === undefined) await this.waitForAgent();
    const dirs = this.kv.get<Dirs>("dirs");
    if (!this.socket || !dirs) throw new Conflict({ error: OFFLINE });
    return dirs;
  }

  transfer = async (cmd: string, stdin: string) =>
    await this.request({ t: "run", id: `transfer-${crypto.randomUUID()}`, cmd, stdin });
  async checkpoint() {
    if (!this.settings || !this.socket || this.booting || !this.running) return;
    if (this.saving) await this.saving;
    this.saving ??= Effect.runPromiseExit(this.save).finally(() => {
      this.saving = undefined;
    });
    Effect.runSync(await this.saving);
  }
  save = Effect.gen({ self: this }, function* save() {
    this.kv.delete("dirty");
    const id = this.exists();
    const prior =
      this.snapshot ?? snapshot(yield* attempt(async () => await this.index.tree(this.settings?.path ?? "", id)));
    this.snapshot = undefined;
    const target = yield* attempt(async () => await bucket(this.settings?.user ?? ""));
    this.snapshot = yield* checkpoint(target, this.index, id, prior, this.transfer);
    log("debug", "host.saved", { host: id, files: this.snapshot.entries.size });
  }).pipe(Effect.repeat({ while: () => this.kv.get("dirty") === true }));

  async boot() {
    const id = this.exists();
    const { settings } = this;
    const providerName = settings?.compute ?? "cloudflare";
    const entries = settings ? await this.index.mount(id, settings.path, providerName) : [];
    this.kv.delete("dirs");
    this.kv.delete("stopped");
    log("info", "host.boot", { host: id, compute: providerName, restored: entries.length > 0 });
    const { runtime } = this;
    if (!runtime) throw new Missing({ error: "missing host runtime" });
    if (this.external) {
      const provider = await this.provider();
      await provider.launch(
        bootstrap(runtime.origin, await this.pairKey(), this.external),
        (sandbox) => this.kv.put("sandbox", sandbox),
        settings ?? {}
      );
    } else {
      const c = this.box;
      const host = this.kv.get<string>("name") ?? "";
      await c.interceptOutboundHttp(AGENT_HOST, this.ctx.exports.Intercept({ props: { host } }));
      const entrypoint = [
        "sh",
        "-c",
        `curl -fsS http://${AGENT_HOST}/agent.js -o /tmp/agent.js && exec bun /tmp/agent.js ws://${AGENT_HOST}/connect /`,
      ];
      c.start({
        image: c.images[settings?.image ?? "base"],
        entrypoint,
        instance: "standard-2",
        enableInternet: true,
        labels: { exp: "olo" },
      });
      await c.setInactivityTimeout(WATCHDOG);
    }
    await this.ctx.storage.setAlarm(Date.now() + TICK_MS);
    await this.online();
    if (settings) {
      if (settings.setup !== undefined) {
        const result = await this.transfer(settings.setup, "");
        if (result.code !== 0) {
          const tail = result.out.trimEnd().slice(-1024);
          throw new Conflict({ error: `Environment setup failed with exit ${result.code}\n${tail}`.trimEnd() });
        }
      }
      this.snapshot = await Effect.runPromise(restore(await bucket(settings.user), snapshot(entries), this.transfer));
    }
  }

  async serve(key: string, cmd: Array<string>, opts: Spawn) {
    await this.up();
    const r = await this.request({ t: "serve", id: crypto.randomUUID(), key, cmd, ...opts });
    if (r.code !== 0) throw new Error(`serve: ${r.out}`);
    return r.out === "started";
  }

  stop(key: string, thread: string) {
    this.turn(key, false);
    this.kv.delete(`live:${thread}`);
    this.send({ t: "kill", id: key });
  }

  trim(key: string, upTo: number) {
    this.send({ t: "trim", id: key, upTo });
  }

  async run(command: Exec, cwd?: string) {
    this.executing++;
    try {
      const result = await this.execute(command, cwd);
      if (result.code === -1 && result.out === OFFLINE) throw unknownResult;
      return result;
    } finally {
      this.executing--;
    }
  }

  private async execute({ cmd, id: key, stdin, checkpoint: save = true }: Exec, cwd?: string) {
    this.exists();
    const id = key === undefined ? crypto.randomUUID() : `exec:${await sha256(key)}`;
    const hash = key === undefined ? undefined : await sha256(JSON.stringify([cmd, stdin, save]));
    let prior = hash === undefined ? undefined : this.kv.get<Receipt>(id);
    if (!prior) {
      await this.up();
      if (hash !== undefined) prior = this.kv.get<Receipt>(id);
    }
    if (prior) {
      if (prior.hash !== hash) throw new Conflict({ error: "command ID already used for a different request" });
      if (prior.result) return prior.result;
      const pending = this.replies.get(id);
      if (pending) return await Effect.runPromise(Deferred.await(pending));
      throw unknownResult;
    }
    if (hash !== undefined) this.kv.put(id, { hash });
    const result = await this.request({ t: "run", id, cmd, stdin, cwd });
    if (hash !== undefined) {
      const recent = this.kv.get<Array<string>>("commands") ?? [];
      if (recent.length >= 256) this.kv.delete(recent.shift() ?? "");
      this.kv.put("commands", [...recent, id]);
      if (result.out.length <= 262_144) this.kv.put(id, { hash, result });
    }
    await this.touch(save);
    return result;
  }

  async files(base: string, files: Record<string, string>) {
    await Effect.forEach(
      Object.entries(files),
      ([path, content]) =>
        Effect.promise(async () => {
          const r = await this.transfer(`umask 077; ${write(`${base}/${path}`)}`, content);
          if (r.code !== 0) throw new Error(r.out);
        }),
      { concurrency: 8, discard: true }
    ).pipe(Effect.runPromise);
  }

  async fork(to: string) {
    const id = this.exists();
    const { settings } = this;
    if (!settings) throw new Conflict({ error: "only cloud hosts can be forked" });
    await this.booting;
    await this.sleeping;
    await this.checkpoint();
    await this.index.copy(id, settings.path, to);
    return settings;
  }

  async pause() {
    await this.saving;
    if (!this.container) throw new Conflict({ error: "remote hosts cannot pause" });
    this.exists();
    const t = Date.now();
    if (this.held && !this.sleeping) throw busyHost;
    await (this.running ? this.suspend("pause") : this.sleeping);
    return { ...this.info(), pause_ms: Date.now() - t };
  }

  async destroy(ending?: string) {
    if (ending !== undefined) await this.booting;
    await this.saving;
    if (this.sleeping) await this.sleeping;
    if (this.kv.get("id") === undefined) return { ok: true };
    if (this.attached(ending)) throw new Conflict({ error: "end this host's threads first" });
    if (this.held) throw busyHost;
    await this.suspend("destroy");
    return { ok: true };
  }

  private get live() {
    return [...this.kv.list({ prefix: "live:" })].map(([key]) => this.ctx.exports.Thread.getByName(key.slice(5)));
  }

  private async suspend(reason: Shutdown) {
    this.sleeping ??= this.shutdown(reason).finally(() => {
      this.sleeping = undefined;
      if (reason === "lost") this.ready.openUnsafe();
    });
    await this.sleeping;
  }

  private async shutdown(reason: Shutdown) {
    if (reason === "pause") {
      const threads = this.live;
      const busy = await Promise.all(threads.map(async (t) => await t.inUse()));
      if (busy.some(Boolean)) throw busyHost;
      await Promise.all(threads.map(async (t) => await t.close("idle")));
    }
    await (reason === "lost" ? this.notify("lost") : this.checkpoint());
    await this.release(reason === "destroy");
    if (reason === "pause") log("info", "host.paused", { host: this.exists() });
    if (reason === "destroy") {
      await this.ctx.storage.deleteAlarm();
      await this.ctx.storage.deleteAll();
    }
  }

  async release(permanent = false) {
    this.halt();
    this.kv.delete("idleAt");
    if (this.external) {
      const id = this.sandbox;
      if (id !== undefined) {
        const provider = await this.provider();
        await provider.destroy(id);
      }
      this.kv.delete("sandbox");
      this.kv.delete("pair");
    } else if (this.container && this.box.running) await this.box.destroy();
    if (this.settings) await this.index.unmount(this.info(), permanent);
    for (const [key] of this.kv.list({ prefix: "active:" })) this.kv.delete(key);
    this.snapshot = undefined;
  }

  halt() {
    this.kv.put("stopped", true);
    this.kv.delete("dirty");
    this.kv.delete("offline");
    this.socket?.close(4001, "stopped");
    this.drop();
  }

  async alarm() {
    if (!this.container) return;
    const offline = this.kv.get<number>("offline");
    if (!this.socket && offline !== undefined) return await this.recover(offline);
    if (!this.running) {
      if (!this.booting && this.settings) await this.index.unmount(this.info());
      return;
    }
    if (!this.socket) {
      if (!this.booting) this.kv.put("offline", Date.now());
      return await this.arm();
    }
    if (!this.held && Date.now() >= (this.kv.get<number>("idleAt") ?? Infinity)) {
      try {
        await this.pause();
        return;
      } catch (error) {
        if (!isBusy(error)) report("host.pause_failed", error, { host: this.kv.get<string>("id") });
      }
    }
    if (this.kv.get("dirty") === true) await this.autosave();
    if (this.sandbox !== undefined) {
      const provider = await this.provider();
      await provider.renew(this.sandbox);
    } else if (!this.external) await this.box.setInactivityTimeout(WATCHDOG);
    await this.arm();
  }

  async arm() {
    const offline = this.kv.get<number>("offline");
    const now = Date.now();
    const idle = this.kv.get<number>("idleAt") ?? Infinity;
    const retry = this.active || this.held || this.kv.get("dirty") === true ? TICK_MS : 250;
    const next = idle > now ? idle : now + retry;
    const tick = this.container && this.running ? Math.min(now + TICK_MS, next) : Infinity;
    const at = offline === undefined ? tick : offline + 1000;
    const { storage } = this.ctx;
    if (at < ((await storage.getAlarm()) ?? Infinity)) await storage.setAlarm(at);
  }

  override async fetch(req: Request) {
    const { pathname, searchParams } = new URL(req.url);
    const [kind = "", key = ""] = pathname.split("/").filter(Boolean);
    const from = Number(searchParams.get("from"));
    if (kind === "proc") return await this.bridge({ t: "attach", id: crypto.randomUUID(), key, from });
    if (this.kv.get("id") === undefined) return Response.json({ error: "not found" }, { status: 404 });
    if (pathname === "/cli") return await this.bridge(searchParams);
    if (this.container && !this.external && new URL(req.url).hostname !== AGENT_HOST) {
      return new Response(null, { status: 401 });
    }
    if (!this.container || this.external) {
      const token = req.headers.get("authorization")?.slice(7) ?? "";
      if ((await sha256(token)) !== this.kv.get("pair")) return new Response(null, { status: 401 });
    }
    if (pathname === "/agent.js") return await agentScript(req);
    if (req.headers.get("upgrade")?.toLowerCase() !== "websocket") return new Response(null, { status: 426 });
    this.socket?.close(4001, "replaced");
    const replacingAgent = this.kv.delete("dirs");
    if (replacingAgent) this.drop();
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  async cli(id: string, params: URLSearchParams, raw: string) {
    try {
      const { args, tty, cwd } = start(raw);
      const { user, account, harness } = cliSession(Object.fromEntries(params));
      const owner = this.ctx.exports.Account.getByName(scoped(user, account));
      const cred = await owner.cli(harness);
      if (cred.error !== undefined) throw new Conflict({ error: cred.error });
      const dirs = await this.up(undefined, harness);
      const home = `${dirs.home}/cli-${await sha256(scoped(harness, account))}`;
      await this.files(home, cred.files ?? {});
      const env: Types.Mutable<Spawn["env"]> = { ...cred.env, HOME: home };
      if (harness === "agy") env.AGY_CLI_FORCE_FILE_TOKEN_STORAGE = "true";
      if (tty) env.TERM = "xterm-256color";
      const dir = cwd?.startsWith("/") === true ? cwd : `${dirs.cwd}/${cwd ?? "."}`;
      if (this.bridges.has(id)) {
        const standalone = tty && harness === "codex" && !args.includes("--no-daemon") ? ["--no-daemon"] : [];
        this.need({ t: "cli", id, cmd: [harness, ...standalone, ...args], env, cwd: dir, tty });
        log("info", "cli.started", { host: this.exists(), harness, tty: tty !== undefined });
        this.watch();
      }
    } catch (error) {
      report("cli.start_failed", error, { host: this.kv.get<string>("id") });
      const ws = this.bridges.get(id);
      ws?.send(JSON.stringify({ error: Schema.is(Conflict)(error) ? error.error : "CLI start failed" }));
      ws?.close(1000);
    }
  }

  async disposeCli(started?: Promise<void>) {
    await started;
    const host = this.exists();
    await this.destroy();
    log("info", "cli.disposed", { host });
  }

  async bridge(m: Extract<ToAgent, { t: "attach" }> | URLSearchParams) {
    const cli = !("t" in m);
    if (!cli) await this.up();
    const id = cli ? crypto.randomUUID() : m.id;
    const { 0: client, 1: server } = new WebSocketPair();
    server.accept();
    this.bridges.set(id, server);
    if (cli) this.terminal.add(id);
    if (!cli) this.need(m);
    let started: Promise<void> | undefined;
    if (!cli) this.watch();
    server.addEventListener("message", (e) => {
      if (cli && !started) {
        started = this.cli(id, m, String(e.data));
        this.ctx.waitUntil(started);
        return;
      }
      this.send({ t: "msg", id, data: String(e.data) });
    });
    server.addEventListener("close", () => {
      if (this.bridges.delete(id)) this.send({ t: "close", id });
      if (cli && this.terminal.delete(id) && !m.has("temporary")) this.ctx.waitUntil(this.touch(true));
      if (cli && m.has("temporary")) {
        this.ctx.waitUntil(this.disposeCli(started));
      }
    });
    return new Response(null, { status: 101, webSocket: client });
  }

  send(m: ToAgent) {
    const ws = this.socket;
    ws?.send(JSON.stringify(m));
    return ws !== undefined;
  }

  need(m: ToAgent) {
    if (!this.send(m)) throw new Conflict({ error: OFFLINE });
  }

  async request(m: ToAgent) {
    const reply = Deferred.makeUnsafe<Reply>();
    this.need(m);
    this.replies.set(m.id, reply);
    this.watch();
    return await Effect.runPromise(Deferred.await(reply));
  }

  watch() {
    if (this.watching) return;
    this.watching = true;
    const tick = Effect.sync(() => {
      if (this.socket === undefined) this.drop();
      this.watching = this.replies.size + this.bridges.size > 0;
      return this.watching;
    });
    this.ctx.waitUntil(
      tick.pipe(Effect.repeat({ schedule: Schedule.spaced("1 second"), while: (active) => active }), Effect.runPromise)
    );
  }

  webSocketMessage(ws: WebSocket, raw: string | ArrayBuffer) {
    if (ws !== this.socket) return;
    const m = parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw));
    if (m.t === "hello" && m.v !== VERSION) return ws.close(4000, "agent outdated");
    if (m.t === "hello") return this.hello(m);
    if (m.t === "reply") {
      const reply = this.replies.get(m.id);
      if (reply) Deferred.doneUnsafe(reply, Effect.succeed({ code: m.code, out: m.out }));
      this.replies.delete(m.id);
      return;
    }
    if (m.t === "msg") return this.bridges.get(m.id)?.send(m.data);
    this.bridges.get(m.id)?.close(m.code);
    this.bridges.delete(m.id);
  }

  hello(dirs: Dirs) {
    const { platform, arch } = dirs;
    log("info", "host.connected", { host: this.kv.get<string>("id"), platform, arch, protocol: VERSION });
    this.kv.put("dirs", dirs);
    this.ready.openUnsafe();
    if (!this.container || this.kv.get("offline") !== undefined) this.ctx.waitUntil(this.notify("reconnected"));
    this.kv.delete("offline");
  }

  drop() {
    for (const b of this.bridges.values()) b.close(1012, OFFLINE);
    this.bridges.clear();
    this.terminal.clear();
    for (const w of this.replies.values()) Deferred.doneUnsafe(w, Effect.succeed({ code: -1, out: OFFLINE }));
    this.replies.clear();
  }

  private async recover(offline: number) {
    const deadline = offline + OFFLINE_MS;
    if (Date.now() < deadline) {
      const id = this.sandbox;
      let gone = !this.running;
      if (id !== undefined) {
        const provider = await this.provider();
        gone = await provider.missing(id);
      }
      if (this.kv.get("offline") !== offline) return;
      if (!gone) return await this.ctx.storage.setAlarm(deadline);
    }
    await this.suspend("lost");
  }

  async notify(kind: Notice) {
    const { live } = this;
    log(kind === "lost" ? "error" : "debug", `host.${kind}`, { host: this.kv.get<string>("id"), threads: live.length });
    await Effect.forEach(live, (thread) => Effect.promise(async () => await thread.notice(kind)), {
      concurrency: 8,
      discard: true,
    }).pipe(Effect.runPromise);
  }

  webSocketClose(ws: WebSocket, code: number) {
    if (code < 4000) ws.close();
    if (this.socket !== undefined) return;
    this.drop();
    if (this.kv.get("id") === undefined || this.kv.get("stopped") === true || this.kv.get("offline") !== undefined) {
      return;
    }
    log("warn", "host.socket_closed", { host: this.kv.get<string>("id"), code });
    if (this.container) this.kv.put("offline", Date.now());
    this.ctx.waitUntil(this.notify("disconnected"));
    this.ctx.waitUntil(this.arm());
  }
}

export class Intercept extends WorkerEntrypoint<Cloudflare.Env, { host: string }> {
  override async fetch(req: Request) {
    const { pathname } = new URL(req.url);
    if (pathname !== "/connect" && pathname !== "/agent.js") return new Response(null, { status: 404 });
    return await this.ctx.exports.Host.getByName(this.ctx.props.host).fetch(req);
  }
}
