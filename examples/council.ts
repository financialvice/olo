#!/usr/bin/env bun
import { BunRuntime } from "@effect/platform-bun";
import { Console, Effect, Stream } from "effect";
import { FetchHttpClient } from "effect/http";

import { client, pages, retryIdempotent } from "./client.ts";

const panel = [
  { harness: "codex", model: "gpt-6-luna" },
  { harness: "claude", model: "haiku" },
  { harness: "agy", model: "gemini-4-hydrogen" },
] as const;

const council = Effect.gen(function* council() {
  const [run = "", ...words] = Bun.argv.slice(2);
  if (!run || !words.length) yield* Effect.fail("Usage: bun examples/council.ts RUN_ID QUESTION");
  const { threads } = yield* client;
  const prefix = `${run}-`;
  const members = yield* Effect.forEach(
    panel,
    (agent) =>
      threads
        .create({
          payload: { id: prefix + agent.harness, agent: { ...agent, effort: "low" }, idleTimeout: "1 minute" },
        })
        .pipe(retryIdempotent),
    { concurrency: 4 }
  );
  const ids = members.map((m) => m.id);
  const end = Effect.validate(ids, (id) => threads.end({ params: { id } }).pipe(retryIdempotent), {
    concurrency: 4,
    discard: true,
  });
  const next = yield* pages(threads, { prefix, types: "turn.completed,thread.error,thread.ended" }).pipe(
    Stream.map((page) => page.events),
    Stream.flattenIterable,
    Stream.rechunk(1),
    Stream.toPull
  );
  const stage = Effect.fn("council.stage")(function* stage(
    name: string,
    voters: ReadonlyArray<string>,
    prompt: (id: string) => string
  ) {
    yield* Effect.forEach(
      voters,
      (id) =>
        threads
          .message({ params: { id }, payload: { id: name, text: prompt(id), priority: "later" } })
          .pipe(retryIdempotent),
      { concurrency: 4 }
    );
    const replies = new Map<string, string>();
    while (replies.size < voters.length) {
      const [e] = yield* next;
      if (!voters.includes(e.thread)) continue;
      const stop = (error: string) => Effect.andThen(end, Effect.fail(`${name} ${e.thread}: ${error}`));
      if (e.type === "thread.ended") return yield* stop("thread ended");
      if (e.type !== "turn.completed" && e.type !== "thread.error") continue;
      if (e.data.messages?.includes(name) !== true) continue;
      if (e.type === "thread.error") return yield* stop(e.data.message);
      if (e.data.error !== null) return yield* stop(e.data.error);
      replies.set(e.thread, e.data.result ?? "");
      yield* Console.error(`${name} ${e.thread}`);
    }
    return (except?: string) => voters.flatMap((id) => (id === except ? [] : [replies.get(id)])).join("\n\n---\n\n");
  }, Effect.timeout("10 minutes"));
  const drafts = yield* stage("draft", ids, () => words.join(" "));
  const reviews = yield* stage(
    "review",
    ids,
    (id) => `Briefly check the other drafts for mistakes and omissions.\n\n${drafts(id)}`
  );
  const final = yield* stage(
    "final",
    ids.slice(0, 1),
    () => `Answer the original question using these reviews.\n\n${reviews()}`
  );
  yield* Console.log(final());
  yield* end;
});
BunRuntime.runMain(
  council.pipe(
    Effect.scoped,
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
    Effect.provide(FetchHttpClient.layer)
  )
);
