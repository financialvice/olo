import { DurableObject } from "cloudflare:workers";

import { harnesses } from "./harness.ts";
import type { Agent, Harness, Io, Msg } from "./harness.ts";

interface Cred {
  env?: Record<string, string>;
  files?: Record<string, string>;
  refresh?: "codex";
}

const WORKSPACE_IDLE_MS = 5 * 60_000;
const SESSION_IDLE_MS = 10 * 60_000;
const enc = new TextEncoder();
const json = (body: unknown, status = 200) => Response.json(body, { status });
const quote = (s: string) => `'${s.replaceAll("'", "'\\''")}'`;

async function* lines(s: ReadableStream) {
  let buf = "";
  for await (const chunk of s.pipeThrough(new TextDecoderStream())) {
    buf += chunk;
    let i: number;
    while ((i = buf.indexOf("\n")) >= 0) {
      const l = buf.slice(0, i);
      buf = buf.slice(i + 1);
      if (l.trim()) yield l;
    }
  }
}

export default {
  async fetch(req: Request, env: Env, ctx: ExecutionContext) {
    if (req.headers.get("authorization") !== `Bearer ${env.OLO_TOKEN}`) return json({ error: "unauthorized" }, 401);
    const url = new URL(req.url);
    const [root, id, sub, ...rest] = url.pathname.split("/").filter(Boolean);
    const body = () => req.json<any>().catch(() => ({}));
    if (root === "accounts" && id) {
      const a = ctx.exports.Account.getByName(id);
      return json(req.method === "PUT" ? await a.put(await body()) : await a.info());
    }
    if (root === "workspaces") {
      if (!id) {
        return req.method === "POST"
          ? json(await workspace(ctx, await body()), 201)
          : json({ error: "not found" }, 404);
      }
      const w = ctx.exports.Workspace.getByName(id);
      const path = `/${rest.join("/")}`;
      if (!sub) return json(req.method === "DELETE" ? await w.destroy() : await w.info());
      if (sub === "pause") return json(await w.pause());
      if (sub === "exec") return json(await w.run((await body()).cmd));
      if (sub === "files" && req.method === "PUT") {
        return json(await w.run(`mkdir -p "$(dirname ${quote(path)})" && cat > ${quote(path)}`, await req.text()));
      }
      if (sub === "files") {
        const r = await w.run(`cat ${quote(path)}`);
        return r.code ? json({ error: r.out }, 404) : new Response(r.out);
      }
    }
    if (root === "sessions") {
      if (!id && req.method === "POST") {
        const b = await body();
        const sid = crypto.randomUUID();
        return json(
          await ctx.exports.Session.getByName(sid).create(sid, {
            ...b,
            workspace: b.workspace ?? (await workspace(ctx, {})).id,
          }),
          201
        );
      }
      url.pathname = `/${[sub, ...rest].filter(Boolean).join("/")}`;
      return ctx.exports.Session.getByName(id).fetch(new Request(url, req));
    }
    return json({ error: "not found" }, 404);
  },
};

async function workspace(ctx: ExecutionContext, { from }: { from?: string }) {
  const id = crypto.randomUUID();
  const snapshot = from ? await ctx.exports.Workspace.getByName(from).snapshot() : undefined;
  return ctx.exports.Workspace.getByName(id).init(id, snapshot);
}

export class Account extends DurableObject<Env> {
  kv = this.ctx.storage.kv;

  put(a: Cred) {
    this.kv.put("account", a);
    return this.info();
  }

  info() {
    const a = this.kv.get("account") as Cred | undefined;
    return a
      ? { env: Object.keys(a.env ?? {}), files: Object.keys(a.files ?? {}), refresh: a.refresh ?? null }
      : { error: "no account" };
  }

  async credential(): Promise<Cred> {
    const a = this.kv.get("account") as Cred;
    return a.refresh === "codex" ? this.codex(a) : a;
  }

  async codex(a: Cred): Promise<Cred> {
    const path = ".codex/auth.json";
    const auth = JSON.parse(a.files![path]);
    const exp =
      JSON.parse(atob(auth.tokens.access_token.split(".")[1].replaceAll("-", "+").replaceAll("_", "/"))).exp * 1000;
    if (exp - Date.now() < 24 * 3_600_000) {
      const r = await fetch("https://auth.openai.com/oauth/token", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          grant_type: "refresh_token",
          client_id: "app_EMoamEEZ73f0CkXaXp7hrann",
          refresh_token: auth.tokens.refresh_token,
        }),
      });
      if (!r.ok) throw new Error(`codex refresh: ${r.status}`);
      const t = await r.json<Record<string, string>>();
      auth.tokens = { ...auth.tokens, ...Object.fromEntries(Object.entries(t).filter(([, v]) => v)) };
      auth.last_refresh = new Date().toISOString();
      this.kv.put("account", { ...a, files: { ...a.files, [path]: JSON.stringify(auth) } });
    }
    return {
      ...a,
      files: { ...a.files, [path]: JSON.stringify({ ...auth, tokens: { ...auth.tokens, refresh_token: "" } }) },
    };
  }
}

export class Workspace extends DurableObject<Env> {
  kv = this.ctx.storage.kv;

  init(id: string, snapshot?: { id: string }) {
    this.kv.put("id", id);
    if (snapshot) this.kv.put("snapshot", snapshot);
    return { id, from: snapshot?.id ?? null };
  }

  info() {
    const running = !!this.ctx.container?.running;
    return {
      id: this.kv.get("id"),
      running,
      paused: !running && !!this.kv.get("snapshot"),
      version: this.env.VERSION.id,
    };
  }

  async up() {
    const c = this.ctx.container!;
    this.kv.put("active", Date.now());
    if (c.running) return;
    const snapshot = this.kv.get("snapshot") as { id: string } | undefined;
    c.start({
      ...(snapshot ? { containerSnapshot: snapshot } : { image: c.images.base }),
      instance: "standard-2",
      enableInternet: true,
      labels: { exp: "olo" },
    });
    await c.setInactivityTimeout(WORKSPACE_IDLE_MS * 2);
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
    for (let i = 0; ; i++) {
      try {
        return void (await (
          await c.exec(["true"])
        ).exitCode);
      } catch (error) {
        if (i > 600) throw error;
        await scheduler.wait(50);
      }
    }
  }

  async exec(cmd: string[], opts: { env?: Record<string, string>; cwd?: string }) {
    await this.up();
    const p = await this.ctx.container!.exec(cmd, { ...opts, stdin: "pipe", stdout: "pipe", stderr: "ignore" });
    return { stdin: p.stdin!, stdout: p.stdout! };
  }

  async run(cmd: string, stdin?: string) {
    await this.up();
    return this.sh(cmd, stdin);
  }

  async sh(cmd: string, stdin?: string) {
    const p = await this.ctx.container!.exec(["sh", "-c", cmd], {
      stderr: "combined",
      ...(stdin === undefined ? {} : { stdin: new Blob([stdin]).stream() }),
    });
    const o = await p.output();
    return { code: o.exitCode, out: new TextDecoder().decode(o.stdout) };
  }

  async files(base: string, files: Record<string, string>) {
    for (const [path, content] of Object.entries(files)) {
      await this.run(`mkdir -p "$(dirname ${quote(`${base}/${path}`)})" && cat > ${quote(`${base}/${path}`)}`, content);
    }
  }

  snapping?: Promise<{ id: string }>;

  snapshot() {
    return (this.snapping ??= (async () => {
      await this.up();
      return this.ctx.container!.snapshotContainer({ name: `ws-${this.kv.get("id")}-${Date.now()}` });
    })().finally(() => (this.snapping = undefined)));
  }

  async pause() {
    if (!this.ctx.container?.running) return this.info();
    const t = Date.now();
    this.kv.put("snapshot", await this.ctx.container.snapshotContainer({ name: `pause-${this.kv.get("id")}-${t}` }));
    await this.ctx.container.destroy();
    return { ...this.info(), pause_ms: Date.now() - t };
  }

  async destroy() {
    await this.ctx.storage.deleteAlarm();
    if (this.ctx.container?.running) await this.ctx.container.destroy();
    return { ok: true };
  }

  async alarm() {
    const c = this.ctx.container;
    if (!c?.running) return;
    const idle = Date.now() - ((this.kv.get("active") as number) ?? 0) > WORKSPACE_IDLE_MS;
    if (idle && Number((await this.sh("grep -l '^PPid:\\s*0$' /proc/[0-9]*/status 2>/dev/null | wc -l")).out) <= 2) {
      return void (await this.pause());
    }
    await c.setInactivityTimeout(WORKSPACE_IDLE_MS * 2);
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }
}

export class Session extends DurableObject<Env> {
  sql = this.ctx.storage.sql;
  kv = this.ctx.storage.kv;
  waiters = new Set<() => void>();
  h?: Harness;
  pipe?: WritableStreamDefaultWriter;
  connecting?: Promise<void>;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql.exec(
      "create table if not exists events (seq integer primary key autoincrement, t integer, type text, data text)"
    );
  }

  get<T = string>(k: string) {
    return this.kv.get(k) as T | undefined;
  }

  append(type: string, data: unknown = {}) {
    this.sql.exec("insert into events (t, type, data) values (?, ?, ?)", Date.now(), type, JSON.stringify(data));
    if (type === "session.idle") this.kv.put("idleAt", Date.now());
    for (const w of this.waiters) w();
  }

  harness() {
    const io: Io = {
      write: (m) => this.write(`${JSON.stringify(m)}\n`),
      emit: (t, d) => this.append(t, d),
      get: (k) => this.kv.get(`h:${k}`) as any,
      set: (k, v) => (v === undefined ? this.kv.delete(`h:${k}`) : this.kv.put(`h:${k}`, v)),
    };
    const agent = this.get<Agent>("agent")!;
    return (this.h ??= new harnesses[agent.harness](agent, io));
  }

  async create(id: string, b: { workspace: string; agent: Agent; account: string; input?: string }) {
    for (const [k, v] of Object.entries({
      id,
      workspace: b.workspace,
      agent: b.agent,
      account: b.account,
      status: "active",
    })) {
      this.kv.put(k, v);
    }
    this.append("session.created", { id, workspace: b.workspace, agent: b.agent });
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
    this.ctx.waitUntil(
      b.input
        ? this.send({ text: b.input })
        : this.connect().catch((error) => this.append("session.error", { message: String(error) }))
    );
    return { id, workspace: b.workspace };
  }

  connect() {
    if (this.pipe && !this.connecting) return Promise.resolve();
    return (this.connecting ??= (async () => {
      const id = this.get("id")!;
      const home = `/olo/sessions/${id}`;
      const cred = await this.ctx.exports.Account.getByName(this.get("account")!).credential();
      const ws = this.ctx.exports.Workspace.getByName(this.get("workspace")!);
      const t = Date.now();
      await ws.up();
      this.append("workspace.ready", { ms: Date.now() - t });
      await ws.files(home, cred.files ?? {});
      const h = this.harness();
      h.pending.clear();
      const { cmd, env } = h.cmd(home);
      const gen = (this.get<number>("gen") ?? 0) + 1;
      this.kv.put("gen", gen);
      const p = await ws.exec(cmd, { env: { ...cred.env, ...env, HOME: home }, cwd: "/workspace" });
      this.pipe = p.stdin.getWriter();
      this.ctx.waitUntil(
        (async () => {
          try {
            for await (const l of lines(p.stdout)) this.line(gen, l);
          } catch {}
          this.exit(gen);
        })()
      );
      await h.start();
    })().finally(() => (this.connecting = undefined)));
  }

  async write(data: string) {
    if (!this.pipe) throw new Error("harness not running");
    await this.pipe.write(enc.encode(data));
  }

  line(gen: number, l: string) {
    if (gen !== this.get<number>("gen")) return;
    try {
      this.harness().line(JSON.parse(l));
    } catch {
      this.append("agent.stdout", { line: l.slice(0, 2000) });
    }
  }

  exit(gen: number) {
    if (gen !== this.get<number>("gen")) return;
    this.pipe = undefined;
    this.append("agent.exited");
    this.harness().complete({ error: "harness exited" });
  }

  async send(m: Msg) {
    if (this.get("status") === "ended") return;
    if (
      m.id &&
      this.sql.exec("select 1 from events where type = 'message' and json_extract(data, '$.id') = ?", m.id).toArray()
        .length
    ) {
      return;
    }
    this.append("message", m);
    for (let i = 0; i < 2; i++) {
      try {
        await this.connect();
        return await this.harness().send(m);
      } catch (error) {
        await this.close();
        if (i) this.append("session.error", { message: String(error) });
      }
    }
  }

  async close() {
    this.kv.put("gen", (this.get<number>("gen") ?? 0) + 1);
    await this.pipe?.close().catch(() => {});
    this.pipe = undefined;
  }

  async events(url: URL) {
    const after = Number(url.searchParams.get("after") ?? 0);
    const types = url.searchParams.get("types")?.split(",");
    const wait = Math.min(Number(url.searchParams.get("wait") ?? 0), 55) * 1000;
    const match = (type: string) =>
      !types || types.some((p) => (p.endsWith("*") ? type.startsWith(p.slice(0, -1)) : type === p));
    const read = () =>
      this.sql
        .exec<{ seq: number; t: number; type: string; data: string }>(
          "select * from events where seq > ? order by seq",
          after
        )
        .toArray()
        .filter((e) => match(e.type))
        .map((e) => ({ ...e, data: JSON.parse(e.data) }));
    let events = read();
    const deadline = Date.now() + wait;
    while (!events.length && Date.now() < deadline) {
      await new Promise<void>((r) => {
        const done = () => (this.waiters.delete(done), r());
        this.waiters.add(done);
        setTimeout(done, deadline - Date.now());
      });
      events = read();
    }
    const last = this.sql.exec<{ seq: number | null }>("select max(seq) as seq from events").one().seq ?? after;
    return { events, next: events.at(-1)?.seq ?? Math.max(after, last) };
  }

  async fetch(req: Request) {
    const url = new URL(req.url);
    const route = `${req.method} ${url.pathname}`;
    if (route === "GET /") {
      return json({
        ...Object.fromEntries(["id", "workspace", "agent", "account", "status"].map((k) => [k, this.get(k)])),
        running: !!this.get("h:running"),
        connected: !!this.pipe,
        version: this.env.VERSION.id,
      });
    }
    if (route === "GET /events") return json(await this.events(url));
    if (route === "POST /messages") return (this.ctx.waitUntil(this.send(await req.json())), json({ ok: true }, 202));
    if (route === "POST /interrupt") return (await this.harness().stop(), json({ ok: true }));
    if (route === "POST /close") return (await this.close(), json({ ok: true }));
    if (route === "DELETE /") return (await this.end(), json({ ok: true }));
    return json({ error: "not found" }, 404);
  }

  async end() {
    if (this.get("status") === "ended") return;
    await this.close();
    this.kv.put("status", "ended");
    await this.ctx.storage.deleteAlarm();
    this.append("session.ended");
  }

  async alarm() {
    if (this.get("status") === "ended") return;
    if (
      this.pipe &&
      !this.get("h:running") &&
      Date.now() - (this.get<number>("idleAt") ?? Date.now()) > SESSION_IDLE_MS
    ) {
      await this.close();
    }
    await this.ctx.storage.setAlarm(Date.now() + 60_000);
  }
}
