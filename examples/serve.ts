const key = Bun.env.OLO_KEY;
if (key === undefined || key === "") throw new Error("Set OLO_KEY to an Olo API key.");
const { origin } = new URL(Bun.env.OLO_URL ?? "https://olo.clad-health.workers.dev");
const pages = new Map([
  ["/", "index.html"],
  ["/html", "html/index.html"],
  ["/effect-ui", "effect-ui/dist/index.html"],
]);

const server = Bun.serve({
  hostname: "127.0.0.1",
  port: Number(Bun.env.PORT ?? 3131),
  async fetch(req, self) {
    const { pathname, search } = new URL(req.url);
    if (req.headers.get("host") !== self.url.host) return new Response(null, { status: 403 });
    const page = pages.get(pathname);
    if (page !== undefined) {
      return new Response(Bun.file(`${import.meta.dir}/${page}`), { headers: { "x-frame-options": "DENY" } });
    }
    if (!/^\/(?:accounts|hosts|threads|keys)(?:\/|$)/u.test(pathname)) return new Response(null, { status: 404 });
    if (req.headers.get("sec-fetch-site") !== "same-origin" || req.headers.get("content-type") !== "application/json") {
      return new Response(null, { status: 403 });
    }
    const res = await fetch(`${origin}${pathname}${search}`, {
      method: req.method,
      body: req.body,
      redirect: "error",
      headers: { authorization: `Bearer ${key}`, "content-type": "application/json" },
    });
    return new Response(res.body, {
      status: res.status,
      headers: { "content-type": "application/json", "cache-control": "no-store" },
    });
  },
});
process.stdout.write(`Examples at ${server.url.href}\n`);
