import { Schema } from "effect";

import { AgentPatch, Cred, Exec, Msg, NewKey, NewSession, NewWorkspace, Restart } from "./api.ts";
import type { Kind } from "./api.ts";
import type { Indexed } from "./users.ts";
import { quote, scoped, sha256, write } from "./util.ts";

export { Account } from "./accounts.ts";
export { Session } from "./session.ts";
export { Key, User } from "./users.ts";
export { Intercept, Workspace } from "./workspace.ts";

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
  key: decode(NewKey),
};
const json = (data: Parameters<typeof Response.json>[0], status = 200) => Response.json(data, { status });
const missing = () => json({ error: "not found" }, 404);
const CORS = {
  "access-control-allow-origin": "*",
  "access-control-allow-methods": "GET, POST, PUT, PATCH, DELETE",
  "access-control-allow-headers": "authorization, content-type",
};
const install = (origin: string) => `set -e
: "\${OLO_KEY:?set OLO_KEY}" "\${OLO_WORKSPACE:?set OLO_WORKSPACE}"
d="$HOME/olo-workspaces/$OLO_WORKSPACE"
command -v bun >/dev/null || { curl -fsSL https://bun.sh/install | bash >&2; PATH="$HOME/.bun/bin:$PATH"; }
mkdir -p "$d" && curl -fsSL -H "authorization: Bearer $OLO_KEY" "${origin}/workspaces/$OLO_WORKSPACE/agent.js" -o "$d/agent.js"
exec bun "$d/agent.js" "${origin.replace(/^http/u, "ws")}/workspaces/$OLO_WORKSPACE/connect" "$OLO_KEY" "$d"
`;

const createWorkspace = async (ctx: ExecutionContext, user: string, from?: string, kind: Kind = "container") => {
  const id = crypto.randomUUID();
  const snapshot =
    from === undefined ? undefined : await ctx.exports.Workspace.getByName(scoped(user, from)).snapshot();
  await ctx.exports.User.getByName(user).index("workspace", id);
  return await ctx.exports.Workspace.getByName(scoped(user, id)).init(id, scoped(user, id), kind, snapshot);
};

const listing = async (ctx: ExecutionContext, user: string, kind: Indexed) => {
  const items = await ctx.exports.User.getByName(user).indexed(kind);
  const info = async ({ id, created }: { id: string; created: number }) => {
    const name = scoped(user, id);
    const i =
      kind === "workspace"
        ? await ctx.exports.Workspace.getByName(name).info()
        : await ctx.exports.Session.getByName(name).info();
    return { ...i, created };
  };
  const all = await Promise.allSettled(items.map(info));
  return json(all.flatMap((r) => (r.status === "fulfilled" ? [r.value] : [])));
};

const workspaces = async (req: Request, ctx: ExecutionContext, user: string, url: URL) => {
  const [, id, sub = "", ...rest] = url.pathname.split("/").filter(Boolean);
  if (id === undefined && req.method === "GET") return await listing(ctx, user, "workspace");
  if (id === undefined) {
    const b = body.workspace(await req.text());
    const w = await createWorkspace(ctx, user, b.from, b.kind);
    const connect =
      w.kind === "remote" ? `curl -fsSL ${url.origin}/connect | OLO_KEY=$OLO_KEY OLO_WORKSPACE=${w.id} sh` : null;
    return json({ ...w, connect }, 201);
  }
  const w = ctx.exports.Workspace.getByName(scoped(user, id));
  if (sub === "connect" || sub === "agent.js") return await w.fetch(req);
  if (!sub && req.method === "DELETE") {
    await ctx.exports.User.getByName(user).index("workspace", id, false);
    return json(await w.destroy());
  }
  if (!sub) return json(await w.info());
  if (sub === "pause") return json(await w.pause());
  if (sub === "exec") {
    const { cmd, id: run } = body.exec(await req.text());
    return json(await w.run(cmd, undefined, run));
  }
  if (sub !== "files") return missing();
  const path = rest.join("/");
  if (req.method === "PUT") return json(await w.run(write(path), await req.text()));
  const r = await w.run(`cat ${quote(path)}`);
  return r.code ? json({ error: r.out }, 404) : new Response(r.out);
};

const createSession = async (req: Request, ctx: ExecutionContext, user: string, url: URL) => {
  const b = body.session(await req.text());
  const sid = crypto.randomUUID();
  const acct = await ctx.exports.Account.getByName(scoped(user, b.account)).info();
  if (acct.harness !== null && acct.harness !== b.agent.harness) {
    return json({ error: `account ${b.account} is for ${acct.harness}` }, 400);
  }
  const created = b.workspace === undefined ? await createWorkspace(ctx, user) : undefined;
  const workspace = b.workspace ?? created?.id ?? "";
  const s = ctx.exports.Session.getByName(scoped(user, sid));
  await ctx.exports.User.getByName(user).index("session", sid);
  return json(await s.create(sid, { ...b, workspace, origin: url.origin, user }), 201);
};

const sessions = async (req: Request, ctx: ExecutionContext, user: string, url: URL) => {
  const [, id, sub = ""] = url.pathname.split("/").filter(Boolean);
  if (id === undefined && req.method === "GET") return await listing(ctx, user, "session");
  if (id === undefined) return await createSession(req, ctx, user, url);
  const s = ctx.exports.Session.getByName(scoped(user, id));
  const q = url.searchParams;
  const route = `${req.method} ${sub}`;
  if (route === "GET ") return json(await s.info());
  if (route === "PATCH ") return json(await s.update(body.patch(await req.text())));
  if (route === "DELETE ") {
    await ctx.exports.User.getByName(user).index("session", id, false);
    return json(await s.end());
  }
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

const keys = async (req: Request, ctx: ExecutionContext, user: string, id?: string) => {
  const u = ctx.exports.User.getByName(user);
  if (req.method === "POST") return json(await u.mint(user, body.key((await req.text()) || "{}").name), 201);
  if (req.method === "DELETE" && id !== undefined) return json(await u.revoke(id));
  return json(await u.list());
};

const accounts = async (req: Request, ctx: ExecutionContext, user: string, id?: string) => {
  const u = ctx.exports.User.getByName(user);
  const info = async (name: string) => ({ name, ...(await ctx.exports.Account.getByName(scoped(user, name)).info()) });
  if (id === undefined) {
    const names = await u.accounts();
    return json(await Promise.all(names.map(info)));
  }
  if (req.method !== "PUT") return json(await info(id));
  await u.accounts(id);
  return json(await ctx.exports.Account.getByName(scoped(user, id)).put(body.cred(await req.text()), user, id));
};

const authenticate = async (req: Request, ctx: ExecutionContext) => {
  const key = req.headers.get("authorization")?.replace(/^Bearer /u, "") ?? "";
  return key ? await ctx.exports.Key.getByName(await sha256(key)).user() : null;
};

const route = async (req: Request, env: Env, ctx: ExecutionContext) => {
  const url = new URL(req.url);
  const [root, id] = url.pathname.split("/").filter(Boolean);
  if (root === "connect") return new Response(install(url.origin), { headers: { "content-type": "text/x-sh" } });
  if (root === "hooks" && id !== undefined && req.method === "POST") {
    const q = url.searchParams;
    const out = await ctx.exports.Session.getByName(id).hook(Number(q.get("h")), q.get("t") ?? "", await req.text());
    return new Response(out, { headers: { "content-type": "application/json" } });
  }
  if (root === "users" && req.method === "POST") {
    if (req.headers.get("authorization") !== `Bearer ${env.OLO_TOKEN}`) return json({ error: "unauthorized" }, 401);
    const user = crypto.randomUUID();
    return json({ user, ...(await ctx.exports.User.getByName(user).mint(user, "default")) }, 201);
  }
  const user = await authenticate(req, ctx);
  if (user === null) return json({ error: "unauthorized" }, 401);
  if (root === "keys") return await keys(req, ctx, user, id);
  if (root === "accounts") return await accounts(req, ctx, user, id);
  if (root === "workspaces") return await workspaces(req, ctx, user, url);
  if (root === "sessions") return await sessions(req, ctx, user, url);
  return missing();
};

const handle = async (req: Request, env: Env, ctx: ExecutionContext) => {
  try {
    return await route(req, env, ctx);
  } catch (error) {
    const message = String(error);
    if (Schema.isSchemaError(error)) return json({ error: message }, 400);
    return json({ error: message }, message.includes("not found") ? 404 : 500);
  }
};

export default {
  async fetch(req: Request, env: Env, ctx: ExecutionContext) {
    if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
    const r = await handle(req, env, ctx);
    if (r.webSocket) return r;
    const out = new Response(r.body, r);
    for (const [k, v] of Object.entries(CORS)) out.headers.set(k, v);
    return out;
  },
};
