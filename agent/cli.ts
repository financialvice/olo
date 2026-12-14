import { mkdirSync } from "node:fs";

import { Effect, Option, Schema } from "effect";

import { CliInput } from "../src/wire.ts";
import type { CliOutput, FromAgent, ToAgent } from "../src/wire.ts";

const parse = Schema.decodeUnknownOption(Schema.fromJsonString(CliInput));

export const cli = Effect.fn("Agent.cli")(function* cli(
  { id, cmd, cwd, env, tty }: Extract<ToAgent, { t: "cli" }>,
  base: Record<string, string>,
  bridges: Map<string, (data?: string) => void>,
  send: (message: FromAgent) => boolean
) {
  const output = (data: typeof CliOutput.Type) => send({ t: "msg", id, data: JSON.stringify(data) });
  const stdout = (data: Uint8Array) => output({ stdout: Buffer.from(data).toString("base64") });
  const run = async () => {
    mkdirSync(cwd, { recursive: true });
    mkdirSync(env.HOME, { recursive: true, mode: 0o700 });
    const child = Bun.spawn([...cmd], {
      cwd,
      env: { ...base, ...env },
      stdin: "pipe",
      stdout: "pipe",
      stderr: "pipe",
      terminal: tty && {
        ...tty,
        data: (_, data) => {
          stdout(data);
        },
      },
    });
    const stop = () => {
      child.terminal?.close();
      if (child.exitCode === null) child.kill("SIGKILL");
    };
    bridges.set(id, (data) => {
      if (data === undefined) return stop();
      const frame = parse(data);
      if (Option.isNone(frame)) return stop();
      const input = frame.value;
      if ("cols" in input) child.terminal?.resize(input.cols, input.rows);
      else if ("stdin" in input) void (child.terminal ?? child.stdin).write(Buffer.from(input.stdin, "base64"));
      else if (child.terminal) child.terminal.write("\u0004");
      else void child.stdin.end();
    });
    try {
      output({ ready: true });
      if (!tty) {
        const stream = async (pipe: ReadableStream<Uint8Array>, channel: "stdout" | "stderr") => {
          for await (const data of pipe) {
            if (channel === "stdout") stdout(data);
            else output({ stderr: Buffer.from(data).toString("base64") });
          }
        };
        await Promise.all([stream(child.stdout, "stdout"), stream(child.stderr, "stderr")]);
      }
      return await child.exited;
    } finally {
      bridges.delete(id);
      stop();
    }
  };
  yield* Effect.tryPromise(run).pipe(
    Effect.match({
      onSuccess: (exit) => output({ exit }),
      onFailure: () => output({ error: "Could not run CLI on host" }),
    })
  );
  send({ t: "close", id, code: 1000 });
});
