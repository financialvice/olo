import { DurableObject } from "cloudflare:workers";
import { Effect, Option, Schema, Semaphore } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import { decodeJwt } from "jose";

import { Missing, CodexLogin, Invalid } from "./api.ts";
import type { Cred, HarnessName, LoginStatus, Model } from "./api.ts";
import type { Runtime } from "./host.ts";
import { log, report } from "./observability.ts";
import { scoped } from "./util.ts";

type Stored = Omit<Cred, "harness"> & { harness: HarnessName };
type Login = typeof CodexLogin.Type;
const readLogin = Schema.decodeUnknownSync(Schema.fromJsonString(CodexLogin));
const replacement = Schema.decodeUnknownEffect(
  Schema.Struct({
    access_token: Schema.NonEmptyString,
    refresh_token: Schema.optional(Schema.NonEmptyString),
  })
);
const rejection = Schema.decodeUnknownOption(
  Schema.Struct({
    error: Schema.Union([Schema.String, Schema.Struct({ code: Schema.String })]),
  })
);

const due = ({ tokens, last_refresh }: Login) => {
  const exp = Option.getOrUndefined(Option.liftThrowable(decodeJwt)(tokens.access_token))?.exp;
  return typeof exp === "number"
    ? exp * 1000 <= Date.now() + 300_000
    : !(Date.parse(last_refresh ?? "") > Date.now() - 8 * 86_400_000);
};

const refresh = Effect.fn("Account.refresh")(
  function* refresh(login: Login, reason: "forced" | "proactive_expiry" | "unauthorized_recovery") {
    const { tokens } = login;
    const request = HttpClientRequest.post("https://auth.openai.com/oauth/token").pipe(
      HttpClientRequest.bodyJsonUnsafe({
        grant_type: "refresh_token",
        refresh_token: tokens.refresh_token,
        client_id: tokens.oauth_provenance?.client_id ?? "app_EMoamEEZ73f0CkXaXp7hrann",
        refresh_reason: reason,
      })
    );
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(request);
    const { status } = response;
    if (status !== 200) {
      const error = Option.getOrUndefined(
        rejection(yield* response.json.pipe(Effect.orElseSucceed(() => null)))
      )?.error;
      const code = typeof error === "string" ? error : error?.code;
      const reauth =
        status === 401 ||
        (status === 400 && code === "invalid_grant") ||
        /^refresh_token_(?:expired|reused|invalidated)$/u.test(code ?? "");
      return yield* Effect.fail({ status, reauth, expired: code === "refresh_token_expired" });
    }
    const updated = yield* replacement(yield* response.json);
    const { account_id, refresh_token, oauth_provenance } = tokens;
    return {
      auth_mode: login.auth_mode,
      tokens: { account_id, refresh_token, oauth_provenance, ...updated },
      last_refresh: new Date().toISOString(),
    };
  },
  (effect, _, reason) =>
    effect.pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.timeout("8 seconds"),
      Effect.match({
        onFailure: (e) => {
          const reauth = "reauth" in e && e.reauth;
          log("warn", "codex.refresh_failed", { reason, reauth, status: "status" in e ? e.status : undefined });
          if (!reauth) return { reauth, error: "Codex refresh unavailable. Try again." };
          return { reauth, error: e.expired ? "Codex session expired." : "Codex session needs sign-in." };
        },
        onSuccess: (login) => {
          log("info", "codex.refreshed", { reason });
          return { login };
        },
      })
    )
);

type Status = typeof LoginStatus.Type;
const rejectionStatus: (error: string) => Status = (error) => {
  if (/expired (?:token|credentials)|(?:token|session|credentials) (?:has |have )?expired/iu.test(error)) {
    return "expired";
  }
  if (
    /authentication required|invalid bearer token|invalid_grant|not logged in|sign-in required|needs sign-in|rejected the account login|api error: 401|401 unauthorized/iu.test(
      error
    )
  ) {
    return "rejected";
  }
  return "unavailable";
};

const probe = Effect.fn("Account.probe")(function* probe(
  objects: Cloudflare.Exports,
  runtime: Runtime,
  account: string,
  harness: HarnessName,
  verify: boolean
) {
  const id = crypto.randomUUID();
  const { user } = runtime;
  const key = scoped(user, id);
  const host = objects.Host.getByName(key);
  const thread = objects.Thread.getByName(key);
  yield* Effect.acquireRelease(
    Effect.promise(async () => await host.init(id, key, "container", runtime)),
    () => Effect.promise(async () => await host.destroy())
  );
  const input = verify ? "Reply only OK. Do not use tools." : undefined;
  const request = { id, agent: { harness }, account, host: id, input };
  yield* Effect.acquireRelease(
    Effect.promise(async () => await thread.create(request, user, "probe")),
    () => Effect.promise(async () => await thread.end())
  );
  if (!verify) yield* Effect.promise(async () => await thread.warm());
  const types = verify ? "turn.completed,thread.error" : "agent.ready,thread.error";
  const {
    events: [event],
  } = yield* Effect.promise(async () => await thread.events({ types, wait: 55 }));
  if (event?.type === "thread.error") return rejectionStatus(event.data.message);
  if (event?.type !== "turn.completed") return "unavailable" as const;
  if (event.data.error !== null) return rejectionStatus(event.data.error);
  return (event.data.result?.trim().length ?? 0) > 0 ? ("valid" as const) : ("unavailable" as const);
}, Effect.scoped);

export class Account extends DurableObject {
  kv = this.ctx.storage.kv;

  candidate?: { cred: Cred; models: Array<Model> };

  get account() {
    const a = this.candidate?.cred ?? this.kv.get<Stored>("account");
    if (!a) throw new Missing({ error: "account not found" });
    return a;
  }

  async check(runtime: Runtime, name: string, candidate?: Cred) {
    const a = candidate ?? this.kv.get<Stored>("account");
    if (
      a === undefined ||
      (a.harness === "codex"
        ? this.kv.get("login") === undefined
        : ![...Object.values(a.env ?? {}), ...Object.values(a.files ?? {})].some((v) => v.trim().length > 0))
    ) {
      return { status: "missing" as const };
    }
    if (candidate) this.candidate = { cred: candidate, models: [] };
    try {
      const status = await Effect.runPromise(probe(this.ctx.exports, runtime, name, a.harness, true));
      log(status === "valid" ? "info" : "warn", "account.checked", { harness: a.harness, status });
      return { status, models: this.candidate?.models };
    } catch (error) {
      report("account.check_failed", error, { harness: a.harness });
      return { status: "unavailable" as const };
    } finally {
      this.candidate = undefined;
    }
  }

  put(a: Stored, runtime: Runtime | undefined, name: string, login?: string, models?: Array<Model>) {
    if (login === undefined) this.kv.delete("login");
    else this.kv.put("login", login);
    this.kv.put("revision", crypto.randomUUID());
    this.kv.put("account", a);
    if (models) this.models(models);
    else {
      this.kv.delete("models");
      if (runtime) this.ctx.waitUntil(Effect.runPromise(probe(this.ctx.exports, runtime, name, a.harness, false)));
    }
    return this.info();
  }

  remove() {
    this.kv.delete("account");
    this.kv.delete("login");
    this.kv.delete("models");
    this.kv.put("revision", crypto.randomUUID());
  }

  requireHarness(name: string, harness: HarnessName) {
    const actual = this.account.harness;
    if (actual !== harness) throw new Invalid({ error: `account ${name} is for ${actual}` });
  }

  info() {
    const a = this.account;
    const models = this.kv.get<Array<Model>>("models") ?? [];
    return {
      harness: a.harness,
      models,
      env: Object.keys(a.env ?? {}),
      files: Object.keys(a.files ?? {}),
    };
  }

  models(models: Array<Model>) {
    if (this.candidate) this.candidate.models = models;
    else this.kv.put("models", models);
  }

  async cli(harness: string) {
    const { account } = this;
    if (account.harness !== harness) return { error: "Account changed. Try again." };
    if (account.harness !== "codex") return { env: account.env, files: account.files };
    const grant = await this.grant();
    if (grant.error !== undefined) return { error: grant.error };
    const tokens = {
      access_token: grant.accessToken,
      id_token: grant.accessToken,
      account_id: grant.chatgptAccountId,
      refresh_token: "",
    };
    return {
      files: {
        ".codex/auth.json": JSON.stringify({
          auth_mode: "chatgptAuthTokens",
          tokens,
          last_refresh: new Date().toISOString(),
        }),
      },
    };
  }

  refreshLock = Semaphore.makeUnsafe(1);

  async login(login: Login, runtime: Runtime | undefined, name: string) {
    const revision = this.kv.get("revision");
    const update = Effect.gen({ self: this }, function* update() {
      const result = yield* refresh(login, "forced");
      if ("error" in result) return result;
      if (this.kv.get("revision") !== revision) return { reauth: false, error: "Account changed during sign-in." };
      return this.put({ harness: "codex" }, runtime, name, JSON.stringify(result.login));
    });
    return await Effect.runPromise(this.refreshLock.withPermit(update));
  }

  async grant(previous?: string, expectedAccount?: string) {
    const grant = Effect.gen({ self: this }, function* grant() {
      const revision = this.kv.get<string>("revision");
      const text = this.kv.get<string>("login");
      if (revision === undefined || text === undefined) return { error: "Codex sign-in required." };
      const login = readLogin(text);
      const { account_id: chatgptAccountId } = login.tokens;
      if (expectedAccount !== undefined && expectedAccount !== chatgptAccountId) {
        return { error: "Codex account changed. Restart the thread." };
      }
      if (previous !== revision && !due(login)) {
        return { accessToken: login.tokens.access_token, chatgptAccountId, revision };
      }
      const result = yield* refresh(login, previous === revision ? "unauthorized_recovery" : "proactive_expiry");
      if ("error" in result) return result;
      if (this.kv.get("revision") !== revision) return { error: "Account changed during refresh." };
      const next = crypto.randomUUID();
      this.kv.put("login", JSON.stringify(result.login));
      this.kv.put("revision", next);
      return { accessToken: result.login.tokens.access_token, chatgptAccountId, revision: next };
    });
    return await Effect.runPromise(this.refreshLock.withPermit(grant));
  }
}
