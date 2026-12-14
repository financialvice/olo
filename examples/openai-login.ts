import { Schema } from "effect";

const { OLO_URL, OLO_KEY } = process.env;
const app = Bun.argv[2] ?? "personal";
if (OLO_URL === undefined || OLO_KEY === undefined || !/^[a-zA-Z0-9_-]{1,64}$/u.test(app)) {
  throw new Error("Set OLO_URL and OLO_KEY and use a simple app name");
}
const origin = new URL(OLO_URL);
if (origin.protocol !== "https:" && origin.hostname !== "127.0.0.1") throw new Error("HTTPS required");
const base = `${origin.origin}/openai/${app}`;
const login = async (method: string, body: Record<string, string | number | null | undefined>) =>
  await fetch(`${base}/login`, {
    method,
    redirect: "error",
    headers: { authorization: `Bearer ${OLO_KEY}`, "content-type": "application/json" },
    body: JSON.stringify(body),
  });
const done = Promise.withResolvers<boolean>();
let authorize: URL | undefined;
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  async fetch(req) {
    const { pathname, searchParams: q } = new URL(req.url);
    if (!authorize || req.method !== "GET" || req.headers.get("host") !== server.url.host) {
      return new Response(null, { status: 404 });
    }
    if (pathname === "/") return Response.redirect(authorize);
    if (pathname !== "/auth/callback" || q.get("state") !== authorize.searchParams.get("state")) {
      return new Response(null, { status: 400 });
    }
    authorize = undefined;
    const code = q.get("code");
    const response =
      code !== null && !q.has("error")
        ? await login("PUT", { code, state: q.get("state"), client_id: q.get("client_id") ?? undefined }).catch(
            () => null
          )
        : undefined;
    const ok = response?.ok === true;
    done.resolve(ok);
    return new Response(
      ok ? "Connected to Olo. You can close this tab." : "Sign-in failed. Run the login command again.",
      { headers: { "cache-control": "no-store", "referrer-policy": "no-referrer" } }
    );
  },
});
try {
  const start = await login("POST", { port: server.port });
  if (!start.ok) throw new Error(`Olo sign-in unavailable (${start.status})`);
  authorize = new URL(Schema.decodeUnknownSync(Schema.Struct({ url: Schema.String }))(await start.json()).url);
  if (authorize.origin !== "https://auth.openai.com") throw new Error("Unexpected authorization server");
  process.stdout.write(`Continue with ChatGPT for ${app} at ${server.url}\n`);
  setTimeout(() => done.resolve(false), 600_000).unref();
  if (!(await done.promise)) throw new Error("ChatGPT sign-in was declined, expired or failed.");
  process.stdout.write(`OpenAI base URL: ${base}/v1\n`);
} finally {
  await server.stop();
}
