import { DurableObject } from "cloudflare:workers";
import { Effect, Schema, Semaphore } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import { base64url, createRemoteJWKSet, jwtVerify } from "jose";

import type { Callback } from "./api.ts";
import { log } from "./observability.ts";

const issuer = "https://auth.openai.com";
const keys = createRemoteJWKSet(new URL(`${issuer}/.well-known/jwks.json`));
export const resource = "https://api.openai.com/v1";
const permission = "chatgpt.tokens.use.direct";
const random = () => base64url.encode(crypto.getRandomValues(new Uint8Array(32)));
const registration = "dynamic_agent_client";
interface Pending {
  state: string;
  nonce: string;
  code_verifier: string;
  redirect_uri: string;
  expires: number;
}
const decodeTokens = Schema.decodeUnknownEffect(
  Schema.Struct({
    access_token: Schema.NonEmptyString,
    refresh_token: Schema.NonEmptyString,
    id_token: Schema.optional(Schema.NonEmptyString),
    expires_in: Schema.Number.check(Schema.isGreaterThan(0)),
    scope: Schema.optional(Schema.String),
  })
);
interface Session {
  access_token: string;
  refresh_token: string;
  expires: number;
}
const unavailable = { error: "ChatGPT authorization unavailable. Try again.", temporary: true };
const signIn = { error: "Sign in with ChatGPT for this app.", temporary: false };
const exchange = Effect.fn("OpenAI.exchange")(
  function* exchange(client_id: string, grant: Record<string, string>) {
    const request = HttpClientRequest.post(`${issuer}/api/accounts/oauth/token`).pipe(
      HttpClientRequest.bodyUrlParams({ client_id, resource, ...grant })
    );
    const response = yield* HttpClient.execute(request);
    if (response.status !== 200) {
      const body = yield* response.json.pipe(Effect.orElseSucceed(() => null));
      const code = typeof body === "object" && body !== null && "error" in body ? body.error : undefined;
      const terminal =
        typeof code === "string" &&
        /^(?:invalid_grant|invalid_refresh_token|token_expired|refresh_token_(?:expired|invalidated|reused))$/u.test(
          code
        );
      log("warn", "openai.authorization_failed", { status: response.status, terminal });
      return yield* Effect.fail(terminal ? signIn : unavailable);
    }
    return yield* decodeTokens(yield* response.json);
  },
  (effect) =>
    effect.pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.timeout("10 seconds"),
      Effect.mapError((e) => ("temporary" in e ? e : unavailable))
    )
);

export class OpenAI extends DurableObject {
  kv = this.ctx.storage.kv;
  lock = Semaphore.makeUnsafe(1);
  async start(port: number) {
    const host = this.kv.get<string>("host") ?? `urn:uuid:${crypto.randomUUID()}`;
    this.kv.put("host", host);
    const client_id = this.kv.get<string>("client") ?? registration;
    const pending = {
      state: random(),
      nonce: random(),
      code_verifier: random(),
      redirect_uri: `http://127.0.0.1:${port}/auth/callback`,
      expires: Date.now() + 600_000,
    };
    this.kv.put("pending", pending);
    const query = new URLSearchParams({
      client_id,
      ext_agent_host_id: host,
      resource,
      response_type: "code",
      scope: `openid profile email offline_access resource.invoke ${permission}`,
      state: pending.state,
      nonce: pending.nonce,
      redirect_uri: pending.redirect_uri,
      code_challenge_method: "S256",
      code_challenge: base64url.encode(
        new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(pending.code_verifier)))
      ),
    });
    if (client_id === registration) query.set("agent_name_hint", "Olo");
    else if (this.kv.get<boolean>("needsConsent") === true) query.set("prompt", "consent");
    return { url: `${issuer}/api/accounts/authorize?${query}` };
  }

  async finish(params: typeof Callback.Type) {
    const finish = Effect.gen({ self: this }, function* finish() {
      const pending = this.kv.get<Pending>("pending");
      const saved = this.kv.get<string>("client");
      const client = params.client_id ?? saved;
      if (
        !pending ||
        pending.state !== params.state ||
        pending.expires <= Date.now() ||
        client === undefined ||
        client === registration ||
        (saved !== undefined && saved !== client)
      ) {
        return yield* Effect.fail(signIn);
      }
      this.kv.delete("pending");
      const { nonce, code_verifier, redirect_uri } = pending;
      const tokens = yield* exchange(client, {
        grant_type: "authorization_code",
        code: params.code,
        code_verifier,
        redirect_uri,
      });
      const { payload } = yield* Effect.tryPromise({
        try: async () =>
          await jwtVerify(tokens.id_token ?? "", keys, {
            issuer,
            audience: client,
            algorithms: ["RS256"],
            requiredClaims: ["sub", "exp", "nonce"],
          }),
        catch: () => signIn,
      });
      const sub = this.kv.get<string>("sub");
      if (payload.nonce !== nonce || payload.sub === undefined || (sub !== undefined && payload.sub !== sub)) {
        return yield* Effect.fail(signIn);
      }
      this.kv.put("client", client);
      this.kv.put("sub", payload.sub);
      if (tokens.scope?.split(" ").includes(permission) !== true) {
        this.kv.put("needsConsent", true);
        return yield* Effect.fail({ error: "ChatGPT plan usage was not granted.", temporary: false });
      }
      this.kv.delete("needsConsent");
      this.save(tokens);
      return { ok: true };
    });
    return await Effect.runPromise(this.lock.withPermit(finish).pipe(Effect.catch(Effect.succeed)));
  }

  private save({ access_token, refresh_token, expires_in }: Effect.Success<ReturnType<typeof exchange>>) {
    this.kv.put("session", { access_token, refresh_token, expires: Date.now() + expires_in * 1000 } satisfies Session);
  }

  async access() {
    const grant = Effect.gen({ self: this }, function* grant() {
      const session = this.kv.get<Session>("session");
      const client = this.kv.get<string>("client");
      if (!session || client === undefined) return signIn;
      if (session.expires > Date.now() + 60_000) return { token: session.access_token };
      const tokens = yield* exchange(client, { grant_type: "refresh_token", refresh_token: session.refresh_token });
      if (tokens.scope !== undefined && !tokens.scope.split(" ").includes(permission)) {
        return yield* Effect.fail(signIn);
      }
      this.save(tokens);
      return { token: tokens.access_token };
    });
    return await Effect.runPromise(
      grant.pipe(
        Effect.catch((error) => {
          if (!error.temporary) this.kv.delete("session");
          return Effect.succeed(error);
        }),
        Semaphore.withPermit(this.lock)
      )
    );
  }
}
