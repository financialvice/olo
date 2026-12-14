import assert from "node:assert/strict";

import { Effect, Schedule } from "effect";
import { FetchHttpClient } from "effect/http";

import { client } from "./client.ts";

const lifecycle = Effect.gen(function* lifecycle() {
  const { hosts, files } = yield* client;
  const path = `checks/${crypto.randomUUID()}`;
  const file = { params: { path: `${path}/check.bin` } };
  const input = new Uint8Array([0, 255, 1]);
  yield* Effect.acquireRelease(files.write({ ...file, payload: input }), () =>
    files.remove({ ...file, query: {} }).pipe(Effect.orDie)
  );
  const { id } = yield* Effect.acquireRelease(
    hosts.create({ payload: { path, idleTimeout: "100 millis" } }),
    (params) => hosts.destroy({ params }).pipe(Effect.orDie)
  );
  const params = { id };
  const result = yield* hosts.exec({ params, payload: { cmd: "sleep 1 && printf x >> check.bin" } });
  assert.equal(result.code, 0, result.out);
  yield* hosts
    .get({ params })
    .pipe(
      Effect.repeat({ while: (h) => !h.paused, schedule: Schedule.spaced("300 millis") }),
      Effect.timeout("20 seconds")
    );
  const saved = yield* files.read(file);
  assert.deepEqual([...saved], [...input, 120]);
  const restored = yield* hosts.exec({ params, payload: { cmd: "base64 check.bin" } });
  assert.equal(restored.out.trim(), new Uint8Array(saved).toBase64());
});

await lifecycle.pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer), Effect.runPromise);
