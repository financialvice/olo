import { Credentials, credentials as daytona } from "@distilled.cloud/daytona/Credentials";
import { executeCommand } from "@distilled.cloud/daytona/process";
import {
  createSandbox as createDaytona,
  deleteSandbox as deleteDaytona,
  getSandbox,
} from "@distilled.cloud/daytona/sandbox";
import type { DaytonaOpContext } from "@distilled.cloud/daytona/sandbox";
import { credentials as e2b, sandboxConnection } from "@distilled.cloud/e2b/Credentials";
import { startProcess } from "@distilled.cloud/e2b/process";
import {
  createSandbox as createE2b,
  deleteSandbox as deleteE2b,
  getSandbox as getE2b,
  setSandboxTimeout,
} from "@distilled.cloud/e2b/sandboxes";
import type { E2BOpContext } from "@distilled.cloud/e2b/sandboxes";
import { Effect, Option, Redacted, Schedule, Stream, Unify } from "effect";
import { FetchHttpClient } from "effect/http";

import { Conflict } from "./api.ts";
import { quote } from "./util.ts";

export const bootstrap = (url: string, key: string) => `set -euo pipefail
if [ "$(id -u)" != 0 ]; then sudo -n mkdir -p /work /homes && sudo -n chown "$(id -u)" /work /homes; fi
export PATH="$HOME/.bun/bin:$PATH"
command -v bun >/dev/null || curl -fsSL --max-time 10 https://bun.sh/install | bash || exit 77
export OLO_PAIR=${quote(key)}
bun -e 'const r = await fetch(process.argv[1], {
  headers: { authorization: "Bearer " + Bun.env.OLO_PAIR },
  redirect: "error", signal: AbortSignal.timeout(20000)
}); if (!r.ok) process.exit(78); await Bun.write("/tmp/agent.js", r)' ${quote(`${url}/agent.js`)} || exit 78
nohup bun /tmp/agent.js ${quote(`${url.replace(/^http/u, "ws")}/connect`)} / >/tmp/olo.log 2>&1 </dev/null &`;

type Allocate = (id: string) => void;
const ttl = 300;
const toolbox = (sandboxId: string, url?: string) =>
  Effect.updateService(
    Credentials,
    Effect.map((c) => ({ ...c, sandboxId, toolboxBaseUrl: url ?? c.toolboxBaseUrl }))
  );
const providers = {
  e2b: {
    name: "E2B",
    image: "template",
    launch: Effect.fn("E2B.launch")(function* launch(command: string, allocated: Allocate, image?: string) {
      const s = yield* createE2b({ templateID: image ?? "base", timeout: ttl, metadata: { app: "olo" } });
      allocated(s.sandboxID);
      const token = s.envdAccessToken;
      const end = yield* startProcess({
        username: "root",
        process: { cmd: "/bin/bash", args: ["-c", command] },
      }).pipe(
        Stream.filter((e) => e._tag === "End"),
        Stream.runHead,
        Effect.provide(
          sandboxConnection({
            sandboxId: s.sandboxID,
            domain: s.domain ?? undefined,
            accessToken: typeof token === "string" ? Redacted.make(token) : token,
          })
        )
      );
      return Option.getOrUndefined(end)?.exitCode;
    }),
    read: (sandboxID: string) => getE2b({ sandboxID }).pipe(Effect.asVoid),
    renew: (sandboxID: string) => setSandboxTimeout({ sandboxID, timeout: ttl }).pipe(Effect.asVoid),
    destroy: (sandboxID: string) => deleteE2b({ sandboxID }).pipe(Effect.catchTag("NotFound", () => Effect.void)),
  },
  daytona: {
    name: "Daytona",
    image: "snapshot",
    launch: Effect.fn("Daytona.launch")(function* launch(command: string, allocated: Allocate, image?: string) {
      const { id } = yield* createDaytona({
        snapshot: image,
        user: "root",
        autoStopInterval: 10,
        autoDeleteInterval: 0,
        labels: { app: "olo" },
      });
      allocated(id);
      const s = yield* getSandbox({ sandboxIdOrName: id }).pipe(
        Effect.repeat({
          while: (box) => box.state !== "started" && box.state !== "error",
          schedule: Schedule.spaced("1 second"),
        })
      );
      if (s.state !== "started") return yield* new Conflict({ error: "Daytona startup failed" });
      const r = yield* executeCommand({ command: `bash -c ${quote(command)}` }).pipe(
        toolbox(id, `${s.toolboxProxyUrl.replace(/\/$/u, "")}/${id}`)
      );
      return r.exitCode;
    }),
    read: (sandboxIdOrName: string) => getSandbox({ sandboxIdOrName }).pipe(Effect.asVoid),
    renew: (sandboxId: string) => executeCommand({ command: "true" }).pipe(toolbox(sandboxId), Effect.asVoid),
    destroy: (sandboxIdOrName: string) =>
      deleteDaytona({ sandboxIdOrName }).pipe(Effect.catchTag("SandboxNotFound", () => Effect.void)),
  },
};
export type Provider = keyof typeof providers;
export const compute = (provider: Provider, key: string) => {
  const apiKey = Redacted.make(key);
  const run = async <A, E>(op: Effect.Effect<A, E, DaytonaOpContext | E2BOpContext>) =>
    await op.pipe(
      Effect.provide([daytona({ apiKey }), e2b({ apiKey }), FetchHttpClient.layer]),
      Effect.timeout("90 seconds"),
      Effect.runPromise
    );
  const { name, image: source, launch, read, renew, destroy } = providers[provider];
  return {
    launch: async (cmd: string, allocated: Allocate, image?: string) =>
      await Unify.unify(launch(cmd, allocated, image)).pipe(
        Effect.catchTag(
          ["NotFound", "BadRequest", "UnprocessableEntity"],
          ({ _tag }) =>
            new Conflict({
              error: `${name} could not launch the sandbox (${_tag}). Check the ${source} in environment.image.`,
            })
        ),
        Effect.catchTag(
          ["Unauthorized", "Forbidden"],
          () => new Conflict({ error: `${name} rejected access. Check the provider key and image permissions.` })
        ),
        Effect.flatMap((code) => {
          if (code === 0) return Effect.void;
          if (code === 77) {
            return new Conflict({ error: `${name} could not install Bun. Check egress or use an image with Bun.` });
          }
          if (code === 78) {
            return new Conflict({
              error: `${name} could not download the host agent. Check sandbox egress to the Olo Worker.`,
            });
          }
          return new Conflict({ error: `${name} launch failed${code === undefined ? "" : ` with exit ${code}`}` });
        }),
        run
      ),
    missing: async (id: string) =>
      await run(
        Unify.unify(read(id)).pipe(
          Effect.timeout("3 seconds"),
          Effect.match({
            onFailure: (e) => e._tag === "NotFound" || e._tag === "SandboxNotFound",
            onSuccess: () => false,
          })
        )
      ),
    renew: async (id: string) => await run(Unify.unify(renew(id))),
    destroy: async (id: string) => await run(Unify.unify(destroy(id))),
  };
};
