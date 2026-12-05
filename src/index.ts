import { DurableObject } from "cloudflare:workers";
import { Schema } from "effect";

import { AgentPatch, Cred, Exec, Msg, NewSession, NewWorkspace, Restart } from "./api.ts";
import type { Kind } from "./api.ts";
import { refresh } from "./codex.ts";
import { quote, write } from "./util.ts";

export { Session } from "./session.ts";
export { Workspace } from "./workspace.ts";

const decode = <S extends Schema.Codec<unknown, unknown>>(s: S) =>
  Schema.decodeUnknownSync(Schema.fromJsonString(s), { onExcessProperty: "error" });
const body = {
  cred: decode(Cred),
  workspace: decode(NewWorkspace),
  exec: decode(Exec),
  session: decode(NewSession),
  message: decode(Msg),
  patch: decode(AgentPatch),
  restart: decode(Restart),
};
const json = (data: Parameters<typeof Response.json>[0], status = 200) => Response.json(data, { status });
const missing = () => json({ error: "not found" }, 404);
const install = (origin: string) => `set -e
t="$1"; id="\${t%%_*}"; d="$HOME/olo-workspaces/$id"
command -v bun >/dev/null || { curl -fsSL https://bun.sh/install | bash >&2; PATH="$HOME/.bun/bin:$PATH"; }
mkdir -p "$d" && curl -fsSL -H "authorization: Bearer $t" "${origin}/workspaces/$id/agent.js" -o "$d/agent.js"
exec bun "$d/agent.js" "${origin.replace(/^http/u, "ws")}/workspaces/$id/connect" "$t" "$d"
`;

const createWorkspace = async (ctx: ExecutionContext, from?: string, kind: Kind = "container") => {
  const id = crypto.randomUUID();
  const snapshot = from === undefined ? undefined : await ctx.exports.Workspace.getByName(from).snapshot();
  return await ctx.exports.Workspace.getByName(id).init(id, kind, snapshot);
};

const workspaces = async (req: Request, ctx: ExecutionContext, id: string | undefined, sub: string, url: URL) => {
  if (id === undefined) {
    const b = body.workspace(await req.text());
    const w = await createWorkspace(ctx, b.from, b.kind);
    const connect = w.token === null ? null : `curl -fsSL ${url.origin}/connect | sh -s ${w.token}`;
    return json({ ...w, connect }, 201);
  }
  const path = url.pathname.split("/").slice(4).join("/");
  const w = ctx.exports.Workspace.getByName(id);
  if (!sub) return json(req.method === "DELETE" ? await w.destroy() : await w.info());
  if (sub === "pause") return json(await w.pause());
  if (sub === "exec") return json(await w.run(body.exec(await req.text()).cmd));
  if (sub !== "files") return missing();
  if (req.method === "PUT") return json(await w.run(write(path), await req.text()));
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
  return missing();
};

const route = async (req: Request, env: Env, ctx: ExecutionContext) => {
  const url = new URL(req.url);
  const [root, id, sub = ""] = url.pathname.split("/").filter(Boolean);
  if (root === "connect" && id === undefined) {
    return new Response(install(url.origin), { headers: { "content-type": "text/x-sh" } });
  }
  if (root === "workspaces" && id !== undefined && (sub === "connect" || sub === "agent.js")) {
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
  if (root === "workspaces") return await workspaces(req, ctx, id, sub, url);
  if (root === "sessions") return await sessions(req, ctx, id, sub, url);
  return missing();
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
    if (a.refresh !== "codex") return a;
    const r = await refresh(a);
    if (r.stored !== a) this.kv.put("account", r.stored);
    return r.cred;
  }
}
