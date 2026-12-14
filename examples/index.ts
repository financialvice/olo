import { Effect } from "effect";

import { connection } from "./client.ts";

const { origin, headers } = Effect.runSync(connection);
const { outputs } = await Bun.build({
  entrypoints: [`${import.meta.dir}/effect-ui/index.html`],
  target: "browser",
  compile: true,
});

const server = Bun.serve({
  hostname: "127.0.0.1",
  port: Number(Bun.env.PORT ?? 3131),
  async fetch(req, self) {
    const { pathname, search } = new URL(req.url);
    if (req.headers.get("host") !== self.url.host) return new Response(null, { status: 403 });
    if (pathname === "/") return new Response(outputs[0], { headers: { "x-frame-options": "DENY" } });
    if (!/^\/(?:accounts|hosts|threads|keys)(?:\/|$)/u.test(pathname)) return new Response(null, { status: 404 });
    if (req.headers.get("sec-fetch-site") !== "same-origin" || req.headers.get("content-type") !== "application/json") {
      return new Response(null, { status: 403 });
    }
    const res = await fetch(`${origin}${pathname}${search}`, {
      method: req.method,
      body: req.body,
      redirect: "error",
      headers: { ...headers, "content-type": "application/json" },
    });
    return new Response(res.body, {
      status: res.status,
      headers: { "content-type": "application/json", "cache-control": "no-store" },
    });
  },
});
process.stdout.write(`Olo at ${server.url.href}\n`);
