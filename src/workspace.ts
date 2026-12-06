import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { Schema } from "effect";

import script from "../agent/dist/agent.txt";
import type { Kind } from "./api.ts";
import { retry, write } from "./util.ts";
import { FromAgent, VERSION } from "./wire.ts";
import type { ToAgent } from "./wire.ts";

type Snapshot = Awaited<ReturnType<Container["snapshotContainer"]>>;
export type Notice = "disconnected" | "reconnected" | "lost";
export interface Spawn {
  env: Record<string, string>;
  cwd: string;
}
interface Dirs {
  cwd: string;
  home: string;
}
interface Reply {
  code: number;
  out: string;
}

const IDLE_MS = 5 * 60_000;
const TICK_MS = 60_000;
const OFFLINE_MS = 60_000;
export const LOST = `workspace offline for more than ${OFFLINE_MS / 1000}s`;
const OFFLINE = "workspace is offline";
const AGENT_HOST = "olo.internal";
const BUSY = `awk '/^State:/{s=$2} /^PPid:/{if(($2==0||$2==1)&&s!="Z")n++} END{print n}' /proc/[0-9]*/status`;
const parse = Schema.decodeUnknownSync(Schema.fromJsonString(FromAgent));

export class Workspace extends DurableObject<Env> {
  kv = this.ctx.storage.kv;
  snapping: Promise<Snapshot> | undefined;
  replies = new Map<string, PromiseWithResolvers<Reply>>();
  bridges = new Map<string, WebSocket>();
  watchdog: ReturnType<typeof setInterval> | undefined;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    const c = ctx.container;
    if (c?.running === true) void ctx.blockConcurrencyWhile(async () => await c.setInactivityTimeout(IDLE_MS * 2));
  }

  get container() {
    return this.kv.get<Kind>("kind") !== "remote";
  }

  get box() {
    const c = this.ctx.container;
    if (!c) throw new Error("workspace has no container");
    return c;
  }

  get socket() {
    return this.ctx.getWebSockets().find((w) => w.readyState === WebSocket.OPEN);
  }

  get sessions() {
    return this.kv.get<Array<string>>("sessions") ?? [];
  }

  init(id: string, name: string, kind: Kind, snapshot?: Snapshot) {
    this.kv.put("id", id);
    this.kv.put("name", name);
    this.kv.put("kind", kind);
    if (snapshot) this.kv.put("snapshot", snapshot);
    return { id, kind, from: snapshot?.id ?? null };
  }

  exists() {
    if (this.kv.get("id") === undefined) throw new Error("workspace not found");
  }

  info() {
    this.exists();
    const connected = this.socket !== undefined;
    const running = this.container ? this.box.running : connected;
    const paused = this.container && !running && this.kv.get("snapshot") !== undefined;
    const cwd = this.kv.get<Dirs>("dirs")?.cwd ?? null;
    return {
      id: this.kv.get<string>("id") ?? null,
      kind: this.kv.get<Kind>("kind") ?? "container",
      running,
      connected,
      paused,
      cwd,
      version: this.env.VERSION.id,
    };
  }

  async up(session?: string) {
    this.exists();
    if (session !== undefined) this.kv.put("sessions", [...new Set([...this.sessions, session])]);
    if (this.container) {
      this.kv.put("active", Date.now());
      if (!this.box.running) await this.boot();
    }
    return await retry(
      () => {
        const dirs = this.kv.get<Dirs>("dirs");
        if (this.socket === undefined || dirs === undefined) throw new Error(LOST);
        return dirs;
      },
      OFFLINE_MS / 50,
      50
    );
  }

  async boot() {
    const c = this.box;
    const snapshot = this.kv.get<Snapshot>("snapshot");
    const agent = `curl -fsS http://${AGENT_HOST}/agent.js -o /tmp/agent.js && exec bun /tmp/agent.js`;
    const entrypoint = ["sh", "-c", `${agent} ws://${AGENT_HOST}/connect "" /`];
    this.kv.delete("dirs");
    this.kv.delete("stopped");
    const workspace = this.kv.get<string>("name") ?? "";
    await c.interceptOutboundHttp(AGENT_HOST, this.ctx.exports.Intercept({ props: { workspace } }));
    const from = snapshot ? { containerSnapshot: snapshot } : { image: c.images.base };
    c.start({ ...from, entrypoint, instance: "standard-2", enableInternet: true, labels: { exp: "olo" } });
    await c.setInactivityTimeout(IDLE_MS * 2);
    await this.ctx.storage.setAlarm(Date.now() + TICK_MS);
  }

  async serve(key: string, cmd: Array<string>, opts: Spawn, port?: number, token?: string) {
    await this.up();
    const r = await this.request({ t: "serve", id: crypto.randomUUID(), key, port, token, cmd, ...opts });
    if (r.code !== 0) throw new Error(`serve: ${r.out}`);
    return r.out === "started";
  }

  stop(key: string) {
    this.send({ t: "kill", id: key });
  }

  trim(key: string, upTo: number) {
    this.send({ t: "trim", id: key, upTo });
  }

  async run(cmd: string, stdin?: string, id: string = crypto.randomUUID()) {
    await this.up();
    return await this.request({ t: "run", id, cmd, stdin });
  }

  async files(base: string, files: Record<string, string>) {
    await Promise.all(
      Object.entries(files).map(async ([path, content]) => await this.run(write(`${base}/${path}`), content))
    );
  }

  async snapshot() {
    this.snapping ??= this.take();
    try {
      return await this.snapping;
    } finally {
      this.snapping = undefined;
    }
  }

  async take() {
    if (!this.container) throw new Error("remote workspaces cannot be snapshotted or forked");
    await this.up();
    return await this.box.snapshotContainer({ name: `ws-${this.kv.get<string>("id")}-${Date.now()}` });
  }

  async pause() {
    if (!this.container) throw new Error("remote workspaces cannot pause");
    if (!this.box.running) return { ...this.info(), pause_ms: 0 };
    const t = Date.now();
    this.kv.put("snapshot", await this.box.snapshotContainer({ name: `pause-${this.kv.get<string>("id")}-${t}` }));
    this.halt();
    await this.box.destroy();
    return { ...this.info(), pause_ms: Date.now() - t };
  }

  async destroy() {
    this.halt();
    await this.ctx.storage.deleteAlarm();
    if (this.container && this.box.running) await this.box.destroy();
    return { ok: true };
  }

  halt() {
    this.kv.put("stopped", true);
    this.kv.delete("offline");
    this.socket?.close(4001, "stopped");
    this.drop();
  }

  async alarm() {
    const offline = this.kv.get<number>("offline");
    if (offline !== undefined && Date.now() - offline >= OFFLINE_MS) await this.lost();
    if (this.container && this.box.running) {
      if (await this.idle()) {
        await this.pause();
        return;
      }
      await this.box.setInactivityTimeout(IDLE_MS * 2);
    }
    await this.arm();
  }

  async idle() {
    if (Date.now() - (this.kv.get<number>("active") ?? 0) <= IDLE_MS || this.socket === undefined) return false;
    const r = await this.request({ t: "run", id: crypto.randomUUID(), cmd: BUSY });
    return r.code === 0 && Number(r.out) <= 2;
  }

  async arm() {
    const offline = this.kv.get<number>("offline");
    const tick = this.container && this.box.running ? Date.now() + TICK_MS : Infinity;
    const at = Math.min(offline === undefined ? Infinity : offline + OFFLINE_MS, tick);
    if (at !== Infinity) await this.ctx.storage.setAlarm(at);
  }

  override async fetch(req: Request) {
    const { pathname, searchParams } = new URL(req.url);
    const [kind = "", key = ""] = pathname.split("/").filter(Boolean);
    const from = Number(searchParams.get("from"));
    if (kind === "proc") return await this.bridge({ t: "attach", id: crypto.randomUUID(), key, from });
    if (this.kv.get("id") === undefined) return Response.json({ error: "not found" }, { status: 404 });
    if (pathname.endsWith("/agent.js")) return new Response(script, { headers: { "content-type": "text/javascript" } });
    for (const ws of this.ctx.getWebSockets()) ws.close(4000, "replaced");
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  async bridge(m: Extract<ToAgent, { t: "attach" }>) {
    await this.up();
    const { id } = m;
    const { 0: client, 1: server } = new WebSocketPair();
    server.accept();
    this.bridges.set(id, server);
    this.need(m);
    this.watch();
    server.addEventListener("message", (e) => {
      this.send({ t: "msg", id, data: String(e.data) });
    });
    server.addEventListener("close", () => {
      if (this.bridges.delete(id)) this.send({ t: "close", id });
    });
    return new Response(null, { status: 101, webSocket: client });
  }

  send(m: ToAgent) {
    const ws = this.socket;
    ws?.send(JSON.stringify(m));
    return ws !== undefined;
  }

  need(m: ToAgent) {
    if (!this.send(m)) throw new Error(OFFLINE);
  }

  async request(m: ToAgent) {
    const pending = this.replies.get(m.id);
    if (pending) return await pending.promise;
    const w = Promise.withResolvers<Reply>();
    this.replies.set(m.id, w);
    this.need(m);
    this.watch();
    return await w.promise;
  }

  watch() {
    this.watchdog ??= setInterval(() => {
      if (this.socket === undefined) this.drop();
      if (this.replies.size + this.bridges.size > 0) return;
      clearInterval(this.watchdog);
      this.watchdog = undefined;
    }, 1000);
  }

  webSocketMessage(ws: WebSocket, raw: string | ArrayBuffer) {
    const m = parse(typeof raw === "string" ? raw : new TextDecoder().decode(raw));
    if (m.t === "hello" && m.v !== VERSION) return ws.close(4000, "agent outdated");
    if (m.t === "hello") return this.hello(m.cwd, m.home);
    if (m.t === "reply") {
      this.replies.get(m.id)?.resolve({ code: m.code, out: m.out });
      this.replies.delete(m.id);
      return;
    }
    if (m.t === "msg") return this.bridges.get(m.id)?.send(m.data);
    this.bridges.get(m.id)?.close(m.code);
    this.bridges.delete(m.id);
  }

  hello(cwd: string, home: string) {
    this.kv.put("dirs", { cwd, home });
    if (this.kv.get("offline") !== undefined) this.ctx.waitUntil(this.notify("reconnected"));
    this.kv.delete("offline");
  }

  drop() {
    for (const b of this.bridges.values()) b.close(1012, OFFLINE);
    this.bridges.clear();
    for (const w of this.replies.values()) w.resolve({ code: -1, out: OFFLINE });
    this.replies.clear();
  }

  async lost() {
    if (this.socket !== undefined) return;
    this.kv.delete("offline");
    await this.notify("lost");
    if (this.container && this.box.running) await this.pause();
  }

  async notify(kind: Notice) {
    await Promise.all(this.sessions.map(async (id) => await this.ctx.exports.Session.getByName(id).notice(kind)));
  }

  webSocketClose(ws: WebSocket, code: number) {
    if (code < 4000) ws.close();
    if (this.socket !== undefined) return;
    this.drop();
    if (this.kv.get("stopped") === true || this.kv.get("offline") !== undefined) return;
    this.kv.put("offline", Date.now());
    this.ctx.waitUntil(this.notify("disconnected"));
    this.ctx.waitUntil(this.arm());
  }
}

export class Intercept extends WorkerEntrypoint<Env, { workspace: string }> {
  override async fetch(req: Request) {
    const { pathname } = new URL(req.url);
    if (pathname !== "/connect" && pathname !== "/agent.js") return new Response(null, { status: 404 });
    return await this.ctx.exports.Workspace.getByName(this.ctx.props.workspace).fetch(req);
  }
}
