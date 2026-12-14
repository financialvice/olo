import { mkdir, rename, rm } from "node:fs/promises";
import { homedir } from "node:os";
import path from "node:path";

import { Data, Effect, Schedule } from "effect";

export interface HostOptions {
  url: string;
  pair: string;
  root?: string;
  signal?: AbortSignal;
}

export class HostError extends Data.TaggedError("HostError")<{ message: string }> {}

const download = Effect.fn("Host.download")(function* download(endpoint: URL, pair: string, script: string) {
  const tmp = `${script}.${crypto.randomUUID()}`;
  yield* Effect.tryPromise({
    try: async (signal) => {
      const res = await fetch(endpoint, { headers: { authorization: `Bearer ${pair}` }, redirect: "error", signal });
      if (!res.ok || res.headers.get("content-type")?.startsWith("text/javascript") !== true) {
        throw new Error(`Olo host download failed (${res.status})`);
      }
      await Bun.write(tmp, await res.arrayBuffer(), { mode: 0o600 });
      await rename(tmp, script);
    },
    catch: (cause) => new HostError({ message: String(cause) }),
  }).pipe(Effect.timeout("30 seconds"), Effect.ensuring(Effect.promise(async () => await rm(tmp, { force: true }))));
});

export const host = Effect.fn("Host.run")(function* run({
  url,
  pair,
  root = path.join(homedir(), ".olo"),
}: Omit<HostOptions, "signal">) {
  const endpoint = yield* Effect.try({
    try: () => new URL("/agent.js", url),
    catch: () => new HostError({ message: "Invalid Olo URL" }),
  });
  if (endpoint.protocol !== "https:" || !pair) {
    return yield* new HostError({ message: "Expected an HTTPS Olo URL and pairing key." });
  }
  const socket = new URL("/connect", endpoint);
  socket.protocol = "wss:";
  const script = path.join(root, "agent.js");
  yield* Effect.promise(async () => await mkdir(root, { recursive: true, mode: 0o700 }));
  const start = Effect.gen(function* startChild() {
    yield* download(endpoint, pair, script).pipe(
      Effect.retry({ times: 3, schedule: Schedule.exponential("1 second") })
    );
    const child = yield* Effect.acquireRelease(
      Effect.try({
        try: () =>
          Bun.spawn(
            [process.execPath, "--no-env-file", "--no-install", "--config=/dev/null", script, socket.href, root],
            {
              env: {
                HOME: homedir(),
                PATH: process.env.PATH,
                USER: process.env.USER,
                SHELL: process.env.SHELL,
                OLO_PAIR: pair,
                OLO_PARENT: String(process.pid),
              },
              stdin: "ignore",
              stdout: "inherit",
              stderr: "inherit",
            }
          ),
        catch: (cause) => new HostError({ message: String(cause) }),
      }),
      (p) =>
        Effect.promise(async () => {
          if (p.exitCode === null) p.kill();
          await p.exited;
        })
    );
    const code = yield* Effect.promise(async () => await child.exited);
    if (code === 0 || child.signalCode === "SIGTERM") return false;
    if (code === 75) return true;
    return yield* new HostError({ message: `Olo host exited (${code})` });
  }).pipe(Effect.scoped);
  return yield* start.pipe(Effect.repeat({ while: (upgrade) => upgrade }), Effect.asVoid);
});

export const runHost = async ({ signal, ...options }: HostOptions) => {
  try {
    await Effect.runPromise(host(options), { signal });
  } catch (error) {
    if (signal?.aborted !== true) throw error;
  }
};
