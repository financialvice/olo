import { Duration, Effect, Option, Schema, Stream } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";
import { HttpApiClient } from "effect/http-api";
import { Command, Component, Query } from "effect/ui";

import {
  Account,
  AgentPatch,
  Api,
  Host,
  Key,
  Kind,
  NewThread,
  RecordedEvent as Event,
  ThreadSummary,
} from "../../src/api.ts";
import { pages } from "../client.ts";

export { Event };
export type { Agent } from "../../src/api.ts";
export type Account = typeof Account.Type;
export type Host = typeof Host.Type;
export type Thread = typeof ThreadSummary.Type;
export type Event = typeof Event.Type;
const str = Schema.optional(Schema.String);
const json = Schema.optional(Schema.Json);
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
const client = HttpApiClient.make(Api, {
  baseUrl: location.origin,
  transformClient: HttpClient.mapRequest(HttpClientRequest.setHeader("content-type", "application/json")),
}).pipe(Effect.provide(FetchHttpClient.layer), Effect.runSync);

const failure = (cause: unknown) => {
  if (typeof cause !== "object" || cause === null) return String(cause);
  if ("_tag" in cause && cause._tag === "Unauthorized") return signedOut;
  return "error" in cause ? String(cause.error) : "Request failed";
};
const request = Effect.mapError(failure);

const live = { error: Schema.String, staleTime: 0, refetchInterval: Duration.seconds(3) };

export class Hosts extends Query.Service<Hosts>()("olo/Hosts", {
  success: Schema.Array(Host),
  ...live,
}) {
  static readonly layer = this.toLayer(() => client.hosts.list().pipe(request));
}

const limit = 500;
export class Threads extends Query.Service<Threads>()("olo/Threads", {
  success: Schema.Array(ThreadSummary),
  ...live,
}) {
  static readonly layer = this.toLayer(() =>
    Stream.paginate("", (before) =>
      client.threads
        .list({ query: before ? { limit, before } : { limit } })
        .pipe(Effect.map((page) => [page, Option.fromNullishOr(page[limit - 1]?.id)] as const))
    ).pipe(Stream.runCollect, request)
  );
}

export class Accounts extends Query.Service<Accounts>()("olo/Accounts", {
  success: Schema.Array(Account),
  error: Schema.String,
  staleTime: Duration.minutes(1),
}) {
  static readonly layer = this.toLayer(() => client.accounts.list().pipe(request));
}

export class Keys extends Query.Service<Keys>()("olo/Keys", {
  success: Schema.Array(Key),
  error: Schema.String,
  staleTime: 0,
}) {
  static readonly layer = this.toLayer(() => client.keys.list().pipe(request));
}

export class Mint extends Command.Service<Mint>()("olo/Mint", {
  args: { name: Schema.String, host: str },
  success: Schema.String,
  error: Schema.String,
  invalidates: () => [Keys],
}) {
  static readonly layer = this.toLayer(({ name, host }) =>
    Effect.gen(function* issue() {
      const result =
        host === undefined
          ? yield* client.keys.mint({ payload: { name } })
          : yield* client.hosts.pair({ params: { id: host } });
      return result.key;
    }).pipe(request)
  );
}

const Action = Schema.TaggedUnion({
  createHost: { kind: Kind },
  pause: { id: Schema.String },
  destroy: { id: Schema.String },
  createThread: { payload: NewThread },
  message: { id: Schema.String, text: Schema.String },
  update: { id: Schema.String, payload: AgentPatch },
  interrupt: { id: Schema.String },
  end: { id: Schema.String },
  revoke: { id: Schema.String },
});
export type Action = typeof Action.Type;
const perform = (action: Action) =>
  Action.match(action, {
    createThread: ({ payload }) => client.threads.create({ payload }).pipe(Effect.map((t) => t.id)),
    createHost: ({ kind }) => client.hosts.create({ payload: { kind } }).pipe(Effect.map((h) => h.id)),
    message: ({ id, text }) => client.threads.message({ params: { id }, payload: { text } }).pipe(Effect.as(id)),
    update: ({ id, payload }) => client.threads.update({ params: { id }, payload }).pipe(Effect.as(id)),
    end: ({ id }) => client.threads.end({ params: { id } }).pipe(Effect.as(id)),
    interrupt: ({ id }) => client.threads.interrupt({ params: { id } }).pipe(Effect.as(id)),
    pause: ({ id }) => client.hosts.pause({ params: { id } }).pipe(Effect.as(id)),
    destroy: ({ id }) => client.hosts.destroy({ params: { id } }).pipe(Effect.as(id)),
    revoke: ({ id }) => client.keys.revoke({ params: { id } }).pipe(Effect.as(id)),
  }).pipe(request);
export class Call extends Command.Service<Call>()("olo/Call", {
  args: { action: Action },
  success: Schema.String,
  error: Schema.String,
  invalidates: () => [Hosts, Threads, Keys],
}) {
  static readonly layer = this.toLayer(({ action }) => perform(action));
}

export const Copy = Command.make("olo/Copy", { args: { text: Schema.String } }, ({ text }) =>
  Effect.tryPromise(async () => {
    await navigator.clipboard.writeText(text);
  }).pipe(Effect.ignore, Effect.as(Component.noop))
);

export const Reload = Command.make("olo/Reload", {}, () =>
  Effect.sync(() => location.reload()).pipe(Effect.as(Component.noop))
);

export const follow = (id: string) =>
  pages(client.threads, {}, id).pipe(
    Stream.mapError(failure),
    Stream.map((page) => page.events)
  );
