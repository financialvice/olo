import { Config, Effect, Predicate, Redacted, Schedule, Schema, Stream } from "effect";
import { HttpClient, HttpClientError, HttpClientRequest } from "effect/http";
import { HttpApiClient } from "effect/http-api";

import { Api } from "../src/api.ts";
import type { EventQuery } from "../src/api.ts";

export const server = (value: string) => {
  const url = URL.parse(value);
  if (!url || url.username || url.password || url.pathname !== "/" || url.search || url.hash) {
    return Effect.fail("Expected an Olo origin, e.g. https://olo.example.com");
  }
  if (url.protocol !== "https:" && !(url.protocol === "http:" && url.hostname === "127.0.0.1")) {
    return Effect.fail("HTTPS required");
  }
  return Effect.succeed(url.origin);
};
export const connection = Effect.gen(function* connect() {
  const { url, key } = yield* Config.all({
    url: Config.String("OLO_URL"),
    key: Config.schema(Schema.Redacted(Schema.NonEmptyString), "OLO_KEY"),
  }).pipe(Effect.mapError(() => "Set OLO_URL and OLO_KEY, or run olo connect for the CLI"));
  return { origin: yield* server(url), headers: { authorization: `Bearer ${Redacted.value(key)}` } };
});
export const http = Effect.gen(function* authorizedClient() {
  const { origin, headers } = yield* connection;
  return (yield* HttpClient.HttpClient).pipe(
    HttpClient.mapRequest(HttpClientRequest.prependUrl(origin)),
    HttpClient.mapRequest(HttpClientRequest.setHeaders(headers))
  );
});
export const client = http.pipe(Effect.flatMap((httpClient) => HttpApiClient.makeWith(Api, { httpClient })));

export const retryIdempotent = Effect.retry({
  schedule: Schedule.min([Schedule.exponential(200), Schedule.spaced("5 seconds")]).pipe(Schedule.jittered),
  times: 8,
  while: (e: unknown) =>
    Predicate.isTagged(e, "Internal") ||
    Predicate.isTagged(e, "Unavailable") ||
    HttpClient.isTransientError(e) ||
    (HttpClientError.isHttpClientError(e) && e.response !== undefined && HttpClient.isTransientResponse(e.response)),
});

export const pages = (
  threads: Effect.Success<typeof client>["threads"],
  { after = 0, wait = 25, ...query }: EventQuery,
  id?: string
) =>
  Stream.unfold(after, (cursor) => {
    const request = { query: { ...query, after: cursor, wait } };
    const read = id === undefined ? threads.activity(request) : threads.events({ ...request, params: { id } });
    return read.pipe(
      retryIdempotent,
      Effect.map((page) => [page, page.next] as const)
    );
  }).pipe(Stream.takeUntil((page) => page.done));
