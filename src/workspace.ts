import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { Schema } from "effect";

import script from "../agent/dist/agent.txt";
import type { Kind } from "./api.ts";
import { retry, write } from "./util.ts";
import { FromAgent } from "./wire.ts";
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
interface Proc {
  out: WritableStreamDefaultWriter<Uint8Array>;
  seq: number;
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
const enc = new TextEncoder();
const parse = Schema.decodeUnknownSync(Schema.fromJsonString(FromAgent));

export class Workspace extends DurableObject<Env> {
  kv = this.ctx.storage.kv;
  snapping: Promise<Snapshot> | undefined;
  procs = new Map<string, Proc>();
  replies = new Map<string, (r: Reply) => void>();
  bridges = new Map<string, WebSocket>();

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
    return this.kv.get<string[]>("sessions") ?? [];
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

  async spawn(cmd: string[], opts: Spawn) {
    await this.up();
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

  async serve(key: string, port: number, cmd: string[], opts: Spawn) {
    await this.up();
    const r = await this.request({ t: "serve", id: crypto.randomUUID(), key, port, cmd, ...opts });
    if (r.code !== 0) throw new Error(`serve: ${r.out}`);
    return r.out === "started";
  }

  stop(key: string) {
    this.send({ t: "kill", id: key });
  }

  async run(cmd: string, stdin?: string) {
    await this.up();
    return await this.request({ t: "run", id: crypto.randomUUID(), cmd, stdin });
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
    for (const id of this.procs.keys()) this.end(id);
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
    const { pathname } = new URL(req.url);
    const authorization = req.headers.get("authorization") ?? "";
    if (pathname.startsWith("/port/")) return await this.port(Number(pathname.split("/")[2]), authorization);
    if (this.kv.get("id") === undefined) return Response.json({ error: "not found" }, { status: 404 });
    if (pathname.endsWith("/agent.js")) return new Response(script, { headers: { "content-type": "text/javascript" } });
    for (const ws of this.ctx.getWebSockets()) ws.close(4000, "replaced");
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  async port(port: number, authorization: string) {
    await this.up();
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

  send(m: ToAgent) {
    const ws = this.socket;
    ws?.send(JSON.stringify(m));
    return ws !== undefined;
  }

  need(m: ToAgent) {
    if (!this.send(m)) throw new Error(OFFLINE);
  }

  async request(m: ToAgent) {
    const { promise, resolve } = Promise.withResolvers<Reply>();
    this.replies.set(m.id, resolve);
    this.need(m);
    return await promise;
  }

  webSocketMessage(_ws: WebSocket, raw: string | ArrayBuffer) {
    const m = parse(raw instanceof ArrayBuffer ? new TextDecoder().decode(raw) : raw);
    if (m.t === "hello") return this.hello(m.cwd, m.home, m.procs);
    if (m.t === "reply") {
      this.replies.get(m.id)?.({ code: m.code, out: m.out });
      this.replies.delete(m.id);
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

  hello(cwd: string, home: string, live: readonly { id: string; seq: number }[]) {
    this.kv.put("dirs", { cwd, home });
    if (this.kv.get("offline") !== undefined) this.ctx.waitUntil(this.notify("reconnected"));
    this.kv.delete("offline");
    const alive = new Set(live.map((r) => r.id));
    for (const id of this.procs.keys()) if (!alive.has(id)) this.end(id);
    for (const r of live) {
      const p = this.procs.get(r.id);
      this.send(p ? { t: "resume", id: r.id, from: p.seq + 1 } : { t: "kill", id: r.id });
    }
  }

  end(id: string) {
    void this.procs.get(id)?.out.close();
    this.procs.delete(id);
  }

  drop() {
    for (const b of this.bridges.values()) b.close(1012, OFFLINE);
    this.bridges.clear();
    for (const resolve of this.replies.values()) resolve({ code: -1, out: OFFLINE });
    this.replies.clear();
  }

  async lost() {
    if (this.socket !== undefined) return;
    this.kv.delete("offline");
    await this.notify("lost");
    for (const id of this.procs.keys()) this.end(id);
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
    return await this.ctx.exports.Workspace.getByName(this.ctx.props.workspace).fetch(req);
  }
}
