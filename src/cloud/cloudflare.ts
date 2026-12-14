import { env, exports as objects } from "cloudflare:workers";
import { Schema } from "effect";

import { Conflict, Invalid } from "../api.ts";
import type { Environment, ProviderKey } from "../api.ts";
import { sha256 } from "../util.ts";

export const connectFirst = () =>
  new Conflict({ error: "Connect Cloudflare with olo connect cloudflare, or specify a paired host." });
export const cloudflare = (key?: ProviderKey) => {
  if (key?.url === undefined) throw connectFirst();
  const { url, apiKey } = key;
  if (!/^https:\/\/[a-z0-9-]+\.[a-z0-9-]+\.workers\.dev$/u.test(url)) {
    throw new Invalid({ error: "Expected an https://worker.account.workers.dev origin." });
  }
  const request = async (path: string, method: string, body?: BodyInit, headers?: Record<string, string>) => {
    const result = await fetch(`${url}/_cloudflare${path}`, {
      method,
      body,
      headers: { authorization: `Bearer ${apiKey}`, ...headers },
      redirect: "manual",
      signal: AbortSignal.timeout(30_000),
    });
    if (result.status === 401) throw new Conflict({ error: "Check the Cloudflare connection key." });
    if (!result.ok) throw new Conflict({ error: `Cloudflare Worker returned ${result.status} for ${method} ${path}.` });
    return result;
  };
  return {
    url,
    check: async () => {
      const response = await request("", "HEAD");
      if (response.headers.get("x-olo-cloudflare") !== "1") {
        throw new Invalid({ error: "Expected a private Olo deployment." });
      }
    },
    get: async (blob: string, options?: { range: { offset: number; length?: number } }) => {
      const r = options?.range;
      const response = await request(
        `/blobs/${blob}`,
        "GET",
        undefined,
        r?.length === undefined ? undefined : { range: `bytes=${r.offset}-${r.offset + r.length - 1}` }
      );
      if (!response.body) throw new Error("Missing blob data");
      return {
        size: Number(response.headers.get("x-size")),
        body: response.body,
        arrayBuffer: async () => await response.arrayBuffer(),
      };
    },
    put: async (blob: string, body: BodyInit, options?: { sha256?: string }) =>
      await request(
        `/blobs/${blob}`,
        "PUT",
        body,
        options?.sha256 === undefined ? undefined : { "x-sha256": options.sha256 }
      ),
    delete: async (blobs: Array<string>) => {
      await request("/blobs", "DELETE", JSON.stringify(blobs));
    },
    launch: async (command: string, allocate: (id: string) => void, { image }: Environment) => {
      const id = crypto.randomUUID();
      allocate(id);
      await request(`/machines/${id}`, "PUT", JSON.stringify({ command, image }));
    },
    renew: async (id: string) => {
      await request(`/machines/${id}`, "PATCH");
    },
    missing: async (id: string) => {
      const result = await request(`/machines/${id}`, "GET");
      return result.status === 204;
    },
    destroy: async (id: string) => {
      await request(`/machines/${id}`, "DELETE");
    },
  };
};
export type Bucket = R2Bucket | ReturnType<typeof cloudflare>;
export const bucket = async (user: string) =>
  user === env.OWNER ? env.FILES : cloudflare(await objects.User.getByName(user).provider("cloudflare"));

const uuid = Schema.String.check(Schema.isUUID());
const machine = Schema.Struct({ command: Schema.String, image: Schema.optionalKey(Schema.String) });
export type Machine = typeof machine.Type;
const blobPath = (id: string) => `cloudflare/${id}`;
const empty = () => new Response(null, { status: 204 });
const authorized = async (req: Request) => {
  const token = req.headers.get("authorization")?.match(/^Bearer (?<key>olo_[a-f0-9]{64})$/u)?.groups?.key;
  return (
    !env.MAIL &&
    token !== undefined &&
    (await objects.Key.getByName(await sha256(token)).user("cloudflare")) === env.OWNER
  );
};
export const resources = async (req: Request, path: string) => {
  if (!(await authorized(req))) return new Response(null, { status: 401 });
  const { method } = req;
  if (method === "HEAD" && path === "/_cloudflare") return new Response(null, { headers: { "x-olo-cloudflare": "1" } });
  if (method === "DELETE" && path === "/_cloudflare/blobs") {
    const ids = await req.json();
    if (!Schema.is(Schema.Array(uuid).check(Schema.isMaxLength(1000)))(ids)) return new Response(null, { status: 400 });
    await env.FILES.delete(ids.map(blobPath));
    return empty();
  }
  const [service, id, ...more] = path.split("/").slice(2);
  if (!Schema.is(uuid)(id) || more.length) return new Response(null, { status: 404 });
  if (service === "machines") {
    const init = method === "PUT" ? await req.json() : undefined;
    if (init !== undefined && !Schema.is(machine)(init)) return new Response(null, { status: 400 });
    const running = await objects.Host.getByName(blobPath(id)).machine(method, init);
    return running ? new Response() : empty();
  }
  if (service === "blobs") return await blob(req, id);
  return new Response(null, { status: 404 });
};
const blob = async (req: Request, id: string) => {
  if (req.method === "GET") {
    const file = await env.FILES.get(blobPath(id), { range: req.headers });
    return file
      ? new Response(file.body, {
          headers: {
            "x-size": String(file.size),
            "cache-control": "no-store",
            "content-type": "application/octet-stream",
          },
        })
      : new Response(null, { status: 404 });
  }
  if (req.method === "PUT") {
    await env.FILES.put(blobPath(id), req.body ?? new ArrayBuffer(0), {
      sha256: req.headers.get("x-sha256") ?? undefined,
    });
    return empty();
  }
  return new Response(null, { status: 405 });
};
