import { Duration, Effect, Option, Schema, Stream } from "effect";
import { Command, Component, Query } from "effect/ui";

const str = Schema.optional(Schema.String);
const num = Schema.optional(Schema.Number);
const json = Schema.optional(Schema.Json);
const nullable = Schema.optional(Schema.NullOr(Schema.String));

const Model = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  efforts: Schema.Array(Schema.String),
  default: Schema.optional(Schema.Boolean),
  effort: str,
});
export const Account = Schema.Struct({
  name: Schema.String,
  harness: Schema.NullOr(Schema.String),
  models: Schema.Array(Model),
});
export type Account = typeof Account.Type;
export const Workspace = Schema.Struct({
  id: Schema.String,
  kind: Schema.String,
  running: Schema.Boolean,
  connected: Schema.Boolean,
  paused: Schema.Boolean,
  cwd: Schema.NullOr(Schema.String),
});
export type Workspace = typeof Workspace.Type;
const Agent = Schema.Struct({ harness: Schema.String, model: str, effort: str });
export type Agent = typeof Agent.Type;
export const Session = Schema.Struct({
  id: Schema.String,
  workspace: Schema.String,
  agent: Agent,
  account: Schema.String,
  status: Schema.String,
  running: Schema.Boolean,
  title: Schema.NullOr(Schema.String),
  updated: Schema.NullOr(Schema.Number),
});
export type Session = typeof Session.Type;
const Data = Schema.Struct({
  text: str,
  result: nullable,
  error: nullable,
  duration_ms: num,
  cost_usd: Schema.optional(Schema.NullOr(Schema.Number)),
  message: json,
  agent: Schema.optional(Agent),
  workspace: str,
  account: str,
  on: str,
  runtime: str,
  resumed: Schema.optional(Schema.Boolean),
  startup_ms: num,
  ms: num,
  line: str,
  reason: str,
  server: str,
  status: str,
});
export const Event = Schema.Struct({ seq: Schema.Number, type: Schema.String, data: Data });
export type Event = typeof Event.Type;
const Part = Schema.Struct({ type: Schema.String, text: str, name: str, input: json, content: json });
export const Output = Schema.Struct({
  type: str,
  method: str,
  message: Schema.optional(Schema.Struct({ content: Schema.Array(Part) })),
  params: Schema.optional(
    Schema.Struct({
      item: Schema.optional(Schema.Struct({ type: Schema.String, command: json, text: json })),
      update: Schema.optional(Schema.Struct({ sessionUpdate: Schema.String, title: json })),
    })
  ),
});

export const signedOut = "Signed out.";
const Failure = Schema.fromJsonString(Schema.Struct({ error: Schema.String }));

const send = <S extends Schema.Codec<unknown, unknown>>(schema: S, method: string, path: string, body?: Schema.Json) =>
  Effect.gen(function* run() {
    const res = yield* Effect.tryPromise({
      try: async () => {
        const r = await fetch(path, {
          method,
          headers: { "content-type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body),
        });
        return { ok: r.ok, status: r.status, text: await r.text() };
      },
      catch: String,
    });
    if (res.status === 401) return yield* Effect.fail(signedOut);
    if (!res.ok) {
      const error = Schema.decodeUnknownOption(Failure)(res.text).pipe(Option.map((f) => f.error));
      return yield* Effect.fail(Option.getOrElse(error, () => `${method} ${path}: ${res.status}`));
    }
    return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(schema))(res.text).pipe(Effect.mapError(String));
  });

const live = { error: Schema.String, staleTime: 0, refetchInterval: Duration.seconds(3) };

export class Workspaces extends Query.Service<Workspaces>()("olo/Workspaces", {
  success: Schema.Array(Workspace),
  ...live,
}) {
  static readonly layer = this.toLayer(() => send(Schema.Array(Workspace), "GET", "/workspaces"));
}

export class Sessions extends Query.Service<Sessions>()("olo/Sessions", { success: Schema.Array(Session), ...live }) {
  static readonly layer = this.toLayer(() => send(Schema.Array(Session), "GET", "/sessions"));
}

export class Accounts extends Query.Service<Accounts>()("olo/Accounts", {
  success: Schema.Array(Account),
  error: Schema.String,
  staleTime: Duration.minutes(1),
}) {
  static readonly layer = this.toLayer(() => send(Schema.Array(Account), "GET", "/accounts"));
}

export const Key = Schema.Struct({ id: Schema.String, name: Schema.NullOr(Schema.String), created: Schema.Number });

export class Keys extends Query.Service<Keys>()("olo/Keys", {
  success: Schema.Array(Key),
  error: Schema.String,
  staleTime: 0,
}) {
  static readonly layer = this.toLayer(() => send(Schema.Array(Key), "GET", "/keys"));
}

export class Mint extends Command.Service<Mint>()("olo/Mint", {
  args: { name: Schema.String },
  success: Schema.String,
  error: Schema.String,
  invalidates: () => [Keys],
}) {
  static readonly layer = this.toLayer(({ name }) =>
    send(Schema.Struct({ key: Schema.String }), "POST", "/keys", name === "" ? {} : { name }).pipe(
      Effect.map((r) => r.key)
    )
  );
}

const Created = Schema.Struct({ id: str });

export class Call extends Command.Service<Call>()("olo/Call", {
  args: { method: Schema.String, path: Schema.String, body: json },
  success: Schema.String,
  error: Schema.String,
  invalidates: () => [Workspaces, Sessions, Keys],
}) {
  static readonly layer = this.toLayer(({ method, path, body }) =>
    send(Created, method, path, body).pipe(Effect.map((r) => r.id ?? ""))
  );
}

export const Copy = Command.make("olo/Copy", { args: { text: Schema.String } }, ({ text }) =>
  Effect.tryPromise(async () => {
    await navigator.clipboard.writeText(text);
  }).pipe(Effect.ignore, Effect.as(Component.noop))
);

const Page = Schema.Struct({ events: Schema.Array(Event), next: Schema.Number });

const step = (batch: ReadonlyArray<Event>, next: number) =>
  [batch, next] satisfies readonly [ReadonlyArray<Event>, number];

export const Reload = Command.make("olo/Reload", {}, () =>
  Effect.sync(() => location.reload()).pipe(Effect.as(Component.noop))
);

export const follow = (id: string) =>
  Stream.unfold(0, (after) =>
    send(Page, "GET", `/sessions/${id}/events?after=${after}&wait=25`).pipe(
      Effect.map((p) => step(p.events, p.next)),
      Effect.catch(() => Effect.as(Effect.sleep(Duration.seconds(3)), step([], after)))
    )
  );
