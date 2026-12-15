import { REGIONS } from "@distilled.cloud/archil/Credentials";
import { env, exports as objects } from "cloudflare:workers";
import {
  Array,
  ByteSize,
  Effect,
  Layer,
  Option,
  Predicate,
  Redacted,
  Schedule,
  Schema,
  SchemaIssue,
  Stream,
} from "effect";
import {
  HttpIncomingMessage,
  HttpRouter,
  HttpServer,
  HttpServerRequest,
  HttpServerResponse,
  Multipart,
} from "effect/http";
import { HttpApiBuilder, HttpApiError, HttpApiSecurity } from "effect/http-api";

import llms from "../docs/dist/llms.txt";
import {
  Api,
  Auth,
  Conflict,
  PublicLimit,
  FeedbackText,
  Forbidden,
  Internal,
  Invalid,
  Missing,
  Observe,
  PlanModels,
  Principal,
  RateLimited,
  Unauthorized,
  Unavailable,
  Validate,
} from "./api.ts";
import type { Exec } from "./api.ts";
import { bucket, cloudflare, connectFirst, resources } from "./cloud/cloudflare.ts";
import { compute } from "./cloud/compute.ts";
import { publish } from "./cloud/storage.ts";
import { hostSettings, unknownResult } from "./host.ts";
import installer from "./install.txt";
import { annotate, observe, requestDetails, report } from "./observability.ts";
import { resource } from "./openai.ts";
import { sessionLifetime } from "./users.ts";
import type { Attachment } from "./users.ts";
import { attempt, quote, scoped, sha256, transient } from "./util.ts";

export { OpenAI } from "./openai.ts";
export { Account } from "./accounts.ts";
export { Thread } from "./thread.ts";
export { Key, User } from "./users.ts";
export { Intercept, Host } from "./host.ts";

const ownerHash = async () => {
  const key = env.OLO_OWNER_KEY ?? "";
  return env.OWNER_KEY_HASH ?? (key.length >= 32 ? await sha256(key) : undefined);
};
const invalid = (error: string) => Invalid.make({ error });
const unauthorized = Unauthorized.make({ error: "unauthorized" });
const internal = (cause: unknown) => {
  report("operation.failed", cause);
  if (Predicate.isObject(cause) && cause.overloaded === true) {
    return Unavailable.make({ error: "Olo is overloaded. Reduce concurrency before retrying." });
  }
  return Internal.make({ error: "Operation failed" });
};
const problem = Schema.decodeUnknownOption(Schema.Union([Invalid, Missing, Conflict]));
const failure = (cause: unknown) => Option.getOrElse(problem(cause), () => internal(cause));
const rpc = <A>(run: () => PromiseLike<A>) => Effect.tryPromise({ try: run, catch: failure });
const backoff = Schedule.exponential(200).pipe(
  Schedule.while(({ input, attempt: retry }) => retry <= 2 && transient(input)),
  Schedule.tap(({ attempt: retry }) => Effect.sync(() => annotate({ retry })))
);
const retryRpc = <A>(run: () => PromiseLike<A>) => attempt(run).pipe(Effect.retry(backoff), Effect.mapError(failure));
const cookie = HttpApiSecurity.apiKey({ in: "cookie", key: "__Host-olo" });
const setSession = (secret: string) =>
  HttpApiBuilder.securitySetCookie(cookie, secret, {
    path: "/",
    sameSite: "strict",
    maxAge: secret ? sessionLifetime : 0,
  });
const sameOrigin = (req: HttpServerRequest.HttpServerRequest) =>
  req.headers["sec-fetch-site"] === "same-origin" &&
  (req.headers.origin === undefined || req.headers.origin === new URL(req.originalUrl).origin);
const readAuth = <A>(read: () => PromiseLike<A>) =>
  attempt(read).pipe(Effect.retry(backoff), Effect.mapError(internal));
const browser = (secret: string) => objects.Key.getByName(`session:${secret}`);
const currentSession = (req: HttpServerRequest.HttpServerRequest) => {
  const secret = req.cookies[cookie.key];
  return env.MAIL && secret?.length === 36 && sameOrigin(req)
    ? readAuth(async () => await browser(secret).session())
    : Effect.succeed(null);
};
const bearer: (typeof Auth.Service)["bearer"] = Effect.fn("Auth.bearer")(function* bearer(app, { credential }) {
  const key = Redacted.value(credential);
  if (!key) {
    const req = yield* HttpServerRequest.HttpServerRequest;
    const session = req.headers.authorization === undefined ? yield* currentSession(req) : null;
    if (!session) return yield* unauthorized;
    return yield* Effect.provideService(app, Principal, session.user);
  }
  const hash = yield* Effect.promise(async () => await sha256(key));
  const user =
    !env.MAIL && (yield* Effect.promise(ownerHash)) === hash
      ? env.OWNER
      : yield* readAuth(async () => await objects.Key.getByName(hash).user());
  if (user === null) return yield* unauthorized;
  return yield* Effect.provideService(app, Principal, user);
});
const ObserveLive = Layer.succeed(Observe, (app, { group, endpoint }) =>
  Effect.gen(function* observed() {
    const { id } = yield* HttpRouter.params;
    requestDetails(group.identifier, endpoint.identifier, endpoint.path, id);
    return yield* Effect.tapError(app, (error) =>
      Effect.sync(() => {
        if (Predicate.hasProperty(error, "_tag") && typeof error._tag === "string") {
          annotate({ error_type: error._tag });
        }
      })
    );
  })
);
const AuthLive = Layer.succeed(Auth, { bearer });
const explain = SchemaIssue.makeFormatterStandardSchemaV1();
const validationError = ({ kind, cause }: HttpApiError.HttpApiSchemaError) => {
  const [issue] = explain(cause.issue).issues;
  const path = [kind.toLowerCase(), ...(issue?.path?.map((s) => String(typeof s === "object" ? s.key : s)) ?? [])].join(
    "."
  );
  const reason = `${path}: ${issue?.message ?? "Invalid value"}`;
  if (kind === "Body" || kind === "ResponseHeaders") {
    annotate({ validation: reason });
    return internal(cause);
  }
  return invalid(reason);
};
const ValidateLive = Layer.succeed(Validate, (app, { endpoint }) =>
  Effect.gen(function* validate() {
    if (!endpoint.query && Object.keys(yield* HttpServerRequest.ParsedSearchParams).length) {
      return yield* invalid("This endpoint does not take query parameters.");
    }
    return yield* Effect.mapError(app, (e) => (HttpApiError.HttpApiSchemaError.is(e) ? validationError(e) : e));
  })
);
const origin = HttpServerRequest.HttpServerRequest.pipe(Effect.map((r) => new URL(r.originalUrl).origin));
const system = HttpApiBuilder.group(Api, "system", (h) =>
  h.handleAll({
    health: () => Effect.succeed({ service: "olo" as const }),
    llms: () => origin.pipe(Effect.map((url) => llms.replace("$OLO_URL", url))),
    install: () =>
      origin.pipe(Effect.map((url) => `url=${quote(url)}\nstart=${env.MAIL ? "login" : "connect"}\n${installer}`)),
  })
);

const tenant = Effect.all([Principal, origin]).pipe(
  Effect.map(([user, url]) => ({
    runtime: { user, origin: url },
    user,
    get index() {
      return objects.User.getByName(user);
    },
    account: (id: string) => objects.Account.getByName(scoped(user, id)),
    openai: (app: string) => objects.OpenAI.getByName(scoped(user, app)),
    host: (id: string) => objects.Host.getByName(scoped(user, id)),
    thread: (id: string) => objects.Thread.getByName(scoped(user, id)),
  }))
);
type Tenant = Effect.Success<typeof tenant>;
const call = <A>(f: (t: Tenant) => PromiseLike<A>) => tenant.pipe(Effect.flatMap((t) => rpc(() => f(t))));
const repeatable = <A>(f: (t: Tenant) => PromiseLike<A>) => tenant.pipe(Effect.flatMap((t) => retryRpc(() => f(t))));
const inference = Effect.fn("OpenAI.inference")(function* inference(app: string, body?: string) {
  const grant = yield* call(async (t) => await t.openai(app).access());
  if ("error" in grant) return yield* grant.temporary ? Unavailable.make(grant) : Conflict.make(grant);
  const response = yield* Effect.tryPromise({
    try: async (signal) =>
      await fetch(resource + (body === undefined ? "/models" : "/responses"), {
        method: body === undefined ? "GET" : "POST",
        body,
        signal,
        redirect: "manual",
        headers: { authorization: `Bearer ${grant.token}`, "content-type": "application/json" },
      }),
    catch: () => Unavailable.make({ error: "OpenAI unavailable. Try again." }),
  });
  const headers = new Headers({ "cache-control": "no-store" });
  for (const key of ["content-type", "retry-after", "x-request-id"]) {
    const value = response.headers.get(key);
    if (value !== null) headers.set(key, value);
  }
  if (body === undefined && response.ok) {
    const plan = yield* attempt(async () => await response.json()).pipe(Effect.mapError(internal));
    if (!Schema.is(PlanModels)(plan)) return yield* Unavailable.make({ error: "Invalid OpenAI model list" });
    const data = plan.models
      .filter((m) => m.visibility === "list")
      .map(({ slug: id }) => ({ id, object: "model", owned_by: "openai", created: 0 }));
    return HttpServerResponse.jsonUnsafe({ ...plan, object: "list", data }, { headers });
  }
  return HttpServerResponse.raw(new Response(response.body, { status: response.status, headers }));
});
const openai = HttpApiBuilder.group(Api, "openai", (h) =>
  h.handleAll({
    start: ({ params, payload }) => call(async (t) => await t.openai(params.app).start(payload.port)),
    finish: ({ params, payload }) =>
      Effect.gen(function* finish() {
        const result = yield* call(async (t) => await t.openai(params.app).finish(payload));
        if ("error" in result) {
          return yield* result.temporary ? Unavailable.make(result) : invalid(result.error);
        }
        return result;
      }),
    models: ({ params }) => inference(params.app),
    responses: ({ params, payload }) => {
      const input = typeof payload.input === "string" ? [{ role: "user", content: payload.input }] : payload.input;
      return inference(params.app, JSON.stringify({ ...payload, input, stream: true, store: false }));
    },
  })
);
const keys = HttpApiBuilder.group(Api, "keys", (h) =>
  h.handleAll({
    list: () => repeatable(async ({ index }) => await index.list()),
    mint: ({ payload }) => call(async ({ user, index }) => await index.mint(user, payload?.name, payload?.scope)),
    revoke: ({ params }) => call(async ({ index }) => await index.revoke(params.id)),
  })
);

const PublicLimitLive = Layer.succeed(PublicLimit, (app, { group }) =>
  Effect.gen(function* limit() {
    const request = yield* HttpServerRequest.HttpServerRequest;
    if (group.identifier === "auth" && request.method !== "POST") return yield* app;
    const key = `${group.identifier}:${request.headers["cf-connecting-ip"] ?? "local"}`;
    const { success } = yield* Effect.tryPromise({
      try: async () => await env.FEEDBACK_LIMIT.limit({ key }),
      catch: internal,
    });
    if (!success) return yield* RateLimited.make({ error: "Try again in a minute." });
    return yield* Effect.provideService(app, HttpIncomingMessage.MaxBodySize, ByteSize.kibibytes(32));
  })
);
const authRpc = <A>(run: () => PromiseLike<A>) => attempt(run).pipe(Effect.mapError(internal));
const codes = () => objects.Key.getByName("login");
const userId = async (email: string) => (email === env.OWNER ? email : await sha256(email));
const badCode = Unauthorized.make({ error: "Invalid or expired sign-in code." });
const verify = Effect.fnUntraced(function* verify({ id, code }: { id: string; code: string }, email?: string) {
  if (!env.MAIL) return yield* invalid("This server uses a key. Run olo connect.");
  const user = yield* authRpc(
    async () =>
      await codes().consume(id, await sha256(id + code), email === undefined ? undefined : await userId(email))
  );
  if (user === null) return yield* badCode;
  return user;
});
const login = HttpApiBuilder.group(Api, "auth", (h) =>
  h.handleAll({
    code: ({ payload, request }) =>
      Effect.gen(function* send() {
        if (!env.MAIL) return yield* invalid("This server uses a key. Run olo connect.");
        const email = payload.email.toLowerCase();
        const id = crypto.randomUUID();
        const code = String(Number.parseInt(crypto.randomUUID().slice(0, 8), 16) % 1_000_000).padStart(6, "0");
        const user = yield* Effect.promise(async () => await userId(email));
        const ip = request.headers["cf-connecting-ip"] ?? "local";
        const reserved = yield* authRpc(
          async () => await codes().reserve(id, user, await sha256(ip), await sha256(id + code))
        );
        if (reserved !== null) return yield* RateLimited.make({ error: reserved });
        const mail = env.MAIL;
        yield* Effect.tryPromise({
          try: async () =>
            await mail.send({
              from: { name: "Olo", email: env.SENDER },
              to: email,
              subject: "Your Olo sign-in code",
              text: `Your Olo code is ${code}. It expires in 10 minutes.

Only enter this code where you requested it. If you didn't request a code, ignore this email.`,
            }),
          catch: (cause) => {
            report("auth.delivery_failed", cause);
            return Unavailable.make({ error: "Could not send a code. Try again in a minute." });
          },
        });
        return { id };
      }),
    verify: ({ payload }) =>
      verify(payload).pipe(
        Effect.flatMap((user) => authRpc(async () => await objects.User.getByName(user).mint(user, payload.name)))
      ),
    session: ({ request }) =>
      currentSession(request).pipe(Effect.map((s) => s && { email: s.email, owner: s.user === env.OWNER })),
    signIn: ({ payload, request }) =>
      Effect.gen(function* signIn() {
        if (!sameOrigin(request)) return yield* unauthorized;
        const email = payload.email.toLowerCase();
        const user = yield* verify(payload, email);
        const secret = crypto.randomUUID();
        yield* authRpc(async () => await browser(secret).signIn(user, email));
        yield* setSession(secret);
        return { email, owner: user === env.OWNER };
      }),
    signOut: ({ request }) =>
      Effect.gen(function* signOut() {
        if (!sameOrigin(request)) return yield* unauthorized;
        const secret = request.cookies[cookie.key];
        if (secret?.length === 36) yield* authRpc(async () => await browser(secret).signOut());
        yield* setSession("");
        return { ok: true };
      }),
  })
);
const inbox = () => objects.User.getByName("feedback");
const readInbox = Effect.fnUntraced(function* readInbox<A>(read: (index: ReturnType<typeof inbox>) => PromiseLike<A>) {
  if ((yield* Principal) !== env.OWNER) return yield* Forbidden.make({ error: "Owner access required" });
  return yield* retryRpc(() => read(inbox()));
});
const multipart = Effect.fnUntraced(function* multipart(
  parts: Stream.Stream<Multipart.Part, Multipart.MultipartError>
) {
  const files: Array<Attachment> = [];
  let text: string | undefined;
  yield* Stream.runForEach(
    parts,
    Effect.fnUntraced(function* readPart(part) {
      if (part._tag === "Field" && part.key === "text" && text === undefined) {
        text = part.value;
      } else if (part._tag === "File" && part.key === "files") {
        if (files.length >= 8) yield* Effect.fail("TooLarge" as const);
        files.push({
          name: part.name.slice(0, 255),
          type: part.contentType.slice(0, 128),
          data: yield* part.contentEffect,
        });
      } else yield* invalid("Expected text and optional files");
    })
  ).pipe(
    Effect.mapError((error) => {
      if (!Multipart.isMultipartError(error)) return error;
      if (error.reason._tag === "Parse") return Invalid.make({ error: "Invalid multipart data" });
      if (error.reason._tag === "InternalError") return internal(error);
      return "TooLarge" as const;
    })
  );
  if (!Schema.is(FeedbackText)(text)) return yield* invalid("Invalid payload at text");
  return { text, files };
});
const feedback = HttpApiBuilder.group(Api, "feedback", (h) =>
  h.handleAll({
    submit: ({ payload }) =>
      Effect.gen(function* submit() {
        const { text, files } = Stream.isStream(payload) ? yield* multipart(payload) : { ...payload, files: [] };
        const result = yield* Effect.tryPromise({
          try: async () => await inbox().submitFeedback(text, files),
          catch: internal,
        });
        if (!result) return yield* RateLimited.make({ error: "Inbox full. Try again tomorrow." });
        annotate({ feedback: result.id, files: files.length, bytes: files.reduce((n, f) => n + f.data.length, 0) });
        return result;
      }),
    list: ({ query }) => readInbox(async (index) => await index.feedback(query.before)),
    download: ({ params }) =>
      Effect.gen(function* download() {
        const data = yield* readInbox(async (index) => await index.attachment(params.id));
        if (!data) return yield* Missing.make({ error: "Attachment not found" });
        return HttpServerResponse.uint8Array(data, {
          headers: {
            "content-disposition": "attachment",
            "x-content-type-options": "nosniff",
            "cache-control": "private, no-store",
          },
        });
      }),
  })
);

const available = async (t: Tenant) => t.user === env.OWNER || (await t.index.provider("cloudflare")) !== undefined;
const requireCloud = async (t: Tenant) => {
  if (!(await available(t))) throw connectFirst();
  return t.runtime;
};
const info = (t: Tenant, name: string) =>
  retryRpc(async () => await t.account(name).info()).pipe(Effect.map((a) => ({ name, ...a })));
const accounts = HttpApiBuilder.group(Api, "accounts", (h) =>
  h.handleAll({
    list: () =>
      Effect.gen(function* list() {
        const t = yield* tenant;
        const names = yield* retryRpc(async () => await t.index.accounts());
        return yield* Effect.forEach(
          names,
          (name) =>
            info(t, name).pipe(
              Effect.asSome,
              Effect.catchTag("Missing", () => Effect.succeedNone)
            ),
          { concurrency: 8 }
        ).pipe(Effect.map(Array.getSomes));
      }),
    get: ({ params }) => tenant.pipe(Effect.flatMap((t) => info(t, params.name))),
    remove: ({ params: { name } }) =>
      call(async (t) => {
        await t.account(name).remove();
        await t.index.accounts(name, true);
        return { ok: true };
      }),
    check: ({ params: { name } }) => call(async (t) => await t.account(name).check(await requireCloud(t), name)),
    put: ({ params: { name }, payload: a, query }) =>
      Effect.gen(function* put() {
        const t = yield* tenant;
        const id = crypto.randomUUID();
        const runtime = (yield* rpc(async () => await available(t))) ? t.runtime : undefined;
        if (query.verify && !("auth_mode" in a) && !runtime) return yield* connectFirst();
        const check =
          query.verify && !("auth_mode" in a)
            ? yield* rpc(async () => await t.account(id).check(t.runtime, id, a))
            : undefined;
        if (check?.status === "unavailable") {
          return yield* Unavailable.make({ error: "Sign-in check unavailable. Try again." });
        }
        if (check && check.status !== "valid") return yield* invalid(`Credentials ${check.status}`);
        const result = yield* rpc(async () =>
          "auth_mode" in a
            ? await t.account(name).login(a, runtime, name)
            : await t.account(name).put(a, runtime, name, undefined, check?.models)
        );
        if ("error" in result) {
          return yield* result.reauth ? invalid(result.error) : Unavailable.make({ error: result.error });
        }
        yield* rpc(async () => await t.index.accounts(name));
        return { name, ...result };
      }),
  })
);

const listHosts = Effect.fn("Host.list")(function* listHosts() {
  const t = yield* tenant;
  const rows = yield* retryRpc(async () => await t.index.hosts());
  return yield* Effect.forEach(
    rows,
    ({ id, created, saved }) => {
      if (saved) return Effect.succeedSome({ ...saved, created, version: env.VERSION.id });
      return retryRpc(async () => await t.host(id).info()).pipe(
        Effect.map((item) => ({ ...item, created })),
        Effect.asSome,
        Effect.catchTag("Missing", () => Effect.succeedNone)
      );
    },
    { concurrency: 8 }
  ).pipe(Effect.map(Array.getSomes));
});

const acknowledge = Effect.as({ ok: true });
const environments = HttpApiBuilder.group(Api, "environments", (h) =>
  h.handleAll({
    list: () => repeatable(async (t) => await t.index.environments()),
    put: ({ params, payload }) => call(async (t) => await t.index.setEnvironment(params.name, payload)),
    remove: ({ params }) => call(async (t) => await t.index.setEnvironment(params.name, null)).pipe(acknowledge),
    providers: () => repeatable(async (t) => await t.index.providers()),
    connect: ({ params, payload }) =>
      call(async (t) => {
        const { provider } = params;
        if (payload.region !== undefined && (provider !== "archil" || !Object.hasOwn(REGIONS, payload.region))) {
          throw new Invalid({ error: `Only Archil takes a region. Choose ${Object.keys(REGIONS).join(", ")}.` });
        }
        if ((provider === "cloudflare") !== (payload.url !== undefined)) {
          throw new Invalid({ error: "Only Cloudflare requires a Worker URL." });
        }
        if (provider === "cloudflare") {
          if (t.user === env.OWNER) {
            throw new Conflict({ error: "This deployment already uses your Cloudflare account." });
          }
          await cloudflare(payload).check();
        } else await compute(provider, payload).check();
        await t.index.setProvider(provider, payload);
      }).pipe(acknowledge),
    disconnect: ({ params }) => call(async (t) => await t.index.setProvider(params.provider, null)).pipe(acknowledge),
  })
);
const files = HttpApiBuilder.group(Api, "files", (h) =>
  h.handleAll({
    list: ({ query }) => repeatable(async (t) => await t.index.listFiles(query.path)),
    read: ({ params }) =>
      repeatable(async (t) => {
        const file = await t.index.file(params.path);
        if (file?.blob === undefined) throw new Missing({ error: "file not found" });
        if (file.bytes === 0) return new Uint8Array();
        const range = { offset: file.offset ?? 0, length: file.bytes };
        const target = await bucket(t.user);
        const object = await target.get(file.blob, { range });
        return object?.body;
      }).pipe(
        Effect.repeat({ while: Predicate.isUndefined, times: 3 }),
        Effect.flatMap((body) => {
          if (body === undefined) return Effect.fail(internal(new Error("Missing file data")));
          const headers = { "content-type": "application/octet-stream", "cache-control": "no-store" };
          return Effect.succeed(HttpServerResponse.raw(new Response(body, { headers })));
        })
      ),
    write: ({ params: { path }, payload }) =>
      call(async (t) => {
        const blob = crypto.randomUUID();
        const bytes = typeof payload === "string" ? new TextEncoder().encode(payload) : new Uint8Array(payload);
        const hash = await sha256(bytes);
        const target = await bucket(t.user);
        await target.put(blob, bytes);
        await publish(
          t.index,
          [[path, blob]],
          async () =>
            await t.index.file(
              path,
              { path, bytes: bytes.length, mode: 420, blob, hash },
              "url" in target ? target.url : undefined
            )
        );
        return { ok: true };
      }),
    remove: ({ params, query }) => call(async (t) => await t.index.remove(params.path, query.recursive === "true")),
  })
);
const createThread = HttpApiBuilder.handler(Api, "threads", "create", ({ payload: b }) =>
  Effect.gen(function* run() {
    const t = yield* tenant;
    const url = yield* origin;
    const id = b.id ?? crypto.randomUUID();
    annotate({ thread: id, harness: b.agent.harness });
    if (b.agent.dynamicTools && b.agent.harness !== "codex") return yield* invalid("Dynamic tools require Codex.");
    const account = b.account ?? b.agent.harness;
    if (b.host !== undefined && [b.environment, b.path, b.idleTimeout].some((v) => v !== undefined)) {
      return yield* invalid("An existing host owns its environment, path and idle timeout.");
    }
    const managed = b.host === undefined ? { id: crypto.randomUUID(), origin: url } : undefined;
    if (managed) yield* Effect.forkChild(Effect.tryPromise(async () => await t.host(managed.id).prewarm()));
    const result = yield* retryRpc(
      async () => await t.thread(id).create({ ...b, account, id }, t.user, "thread", managed)
    );
    annotate({ host: result.host });
    return result;
  })
);

const command = Effect.fn("Host.command")(function* command(
  kind: "host" | "thread",
  id: string,
  { id: key, ...cmd }: Exec
) {
  const t = yield* tenant;
  const thread = kind === "thread" ? yield* retryRpc(async () => await t.thread(id).info()) : undefined;
  if (thread?.status === "ended") return yield* Conflict.make({ error: "thread ended" });
  const host = thread?.host ?? id;
  const commandId = key === undefined ? undefined : scoped(kind, scoped(id, key));
  const run = attempt(async () => await t.host(host).run({ ...cmd, id: commandId }, thread?.cwd));
  annotate({ host });
  const result = yield* (key === undefined ? run : Effect.retry(run, backoff)).pipe(
    Effect.mapError((cause) => (transient(cause) ? unknownResult : failure(cause)))
  );
  annotate({ exit_code: result.code });
  return result;
});
const upgrade = (request: HttpServerRequest.HttpServerRequest) => {
  if (
    request.headers.origin !== undefined &&
    request.headers.authorization === undefined &&
    request.headers.origin !== new URL(request.originalUrl).origin
  ) {
    return unauthorized;
  }
  if (request.headers.upgrade?.toLowerCase() !== "websocket") {
    return invalid("Expected a WebSocket upgrade");
  }
  return Effect.void;
};
const hosts = HttpApiBuilder.group(Api, "hosts", (h) =>
  h.handleAll({
    cli: ({ params: { harness }, query, request }) =>
      Effect.gen(function* cli() {
        yield* upgrade(request);
        const t = yield* tenant;
        const account = query.account ?? harness;
        yield* retryRpc(async () => await t.account(account).requireHarness(account, harness));
        const id = query.host ?? crypto.randomUUID();
        annotate({ host: id, harness });
        const params = new URLSearchParams({ user: t.user, account, harness });
        if (query.host === undefined) {
          yield* retryRpc(
            async () => await t.host(id).init(id, scoped(t.user, id), "container", await requireCloud(t))
          );
          params.set("temporary", "true");
        }
        return HttpServerResponse.raw(
          yield* rpc(
            async () => await t.host(id).fetch(`https://olo/cli?${params}`, { headers: { upgrade: "websocket" } })
          )
        );
      }),
    list: listHosts,
    create: ({ payload }) =>
      Effect.gen(function* create() {
        const t = yield* tenant;
        const { from, kind = "container", environment, path } = payload;
        if (kind === "remote" && [from, path, environment, payload.idleTimeout].some((v) => v !== undefined)) {
          return yield* invalid("Remote hosts manage their own environment.");
        }
        if (from !== undefined && (environment !== undefined || path !== undefined)) {
          return yield* invalid("A fork inherits its environment and copies /work to a new scratch path.");
        }
        const id = crypto.randomUUID();
        const url = yield* origin;
        annotate({ host: id, kind });
        const options =
          kind === "remote" ? undefined : yield* rpc(async () => await hostSettings(objects, t.user, url, id, payload));
        const machine = yield* retryRpc(async () => await t.host(id).init(id, scoped(t.user, id), kind, options));
        yield* retryRpc(async () => await t.index.index(machine));
        return { id, kind, from: payload.from ?? null };
      }),
    get: ({ params }) => repeatable(async (t) => await t.host(params.id).info()),
    update: ({ params, payload }) =>
      Effect.gen(function* update() {
        const t = yield* tenant;
        const { environment, idleTimeout } = payload;
        if (environment === undefined && idleTimeout === undefined) {
          return yield* invalid("Provide environment or idleTimeout");
        }
        const settings =
          environment === undefined
            ? undefined
            : yield* retryRpc(async () => await t.index.resolveEnvironment(environment));
        return yield* rpc(async () => await t.host(params.id).update(idleTimeout, settings));
      }),
    pair: ({ params }) => call(async (t) => await t.host(params.id).pair()),
    pause: ({ params }) => call(async (t) => await t.host(params.id).pause()),
    destroy: ({ params }) =>
      repeatable(async (t) => {
        const result = await t.host(params.id).destroy();
        await t.index.removeHost(params.id);
        return result;
      }),
    exec: ({ params, payload }) => command("host", params.id, payload),
  })
);
const threads = HttpApiBuilder.group(Api, "threads", (h) =>
  h.handleAll({
    list: ({ query }) => repeatable(async (t) => await t.index.threads(query)),
    activity: ({ query }) => repeatable(async (t) => await t.index.activity(query)),
    create: createThread,
    get: ({ params }) => repeatable(async (t) => await t.thread(params.id).info()),
    update: ({ params, payload }) => call(async (t) => await t.thread(params.id).update(payload)),
    codex: ({ params, request }) =>
      Effect.gen(function* connect() {
        yield* upgrade(request);
        const res = yield* call(
          async (t) => await t.thread(params.id).fetch("https://olo/codex", { headers: { upgrade: "websocket" } })
        );
        return HttpServerResponse.raw(res);
      }),
    events: ({ params, query }) => repeatable(async (t) => await t.thread(params.id).events(query)),
    message: ({ params, payload }) => {
      const message = { ...payload, id: payload.id ?? crypto.randomUUID() };
      return repeatable(async (t) => await t.thread(params.id).message(message));
    },
    interrupt: ({ params }) => call(async (t) => await t.thread(params.id).interrupt()),
    close: ({ params }) => call(async (t) => await t.thread(params.id).close()),
    restart: ({ params, payload }) => call(async (t) => await t.thread(params.id).restart(payload?.account)),
    end: ({ params }) => repeatable(async (t) => await t.thread(params.id).end()),
    exec: ({ params, payload }) => command("thread", params.id, payload),
  })
);

const routes = HttpApiBuilder.layer(Api, { openapiPath: "/openapi.json" }).pipe(
  Layer.provide([system, login, keys, accounts, openai, hosts, threads, feedback, environments, files]),
  Layer.provide([ObserveLive, AuthLive, ValidateLive, PublicLimitLive, HttpServer.layerServices]),
  Layer.merge(
    HttpRouter.cors({
      exposedHeaders: ["x-request-id", "x-olo-request-id", "retry-after"],
      allowedHeaders: ["authorization", "content-type"],
    })
  )
);
const { handler } = HttpRouter.toWebHandler(routes, { disableLogger: true, routerConfig: { maxParamLength: 4096 } });

export default {
  fetch: observe(async (req) => {
    const url = new URL(req.url);
    if (url.pathname.startsWith("/_cloudflare")) return await resources(req, url.pathname);
    if (url.pathname === "/agent.js" || url.pathname === "/connect") {
      const hex = /^Bearer (?<id>[a-f0-9]{64})\./u.exec(req.headers.get("authorization") ?? "")?.groups?.id;
      if (hex === undefined) return Response.json({ error: "invalid pairing" }, { status: 401 });
      return await objects.Host.get(objects.Host.idFromString(hex)).fetch(req);
    }
    return await handler(req);
  }),
};
