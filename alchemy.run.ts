import { Container, DurableObject, Email, R2, Worker, Workers, providers } from "@alchemy.run/cloudflare";
import type { InferEnv } from "@alchemy.run/cloudflare";
import { AlchemyContext, Stack, Stage, localState } from "alchemy";
import { Config, Effect, Redacted, Schema } from "effect";

import { sha256 } from "./src/util.ts";

const positive = (name: string, fallback: number) =>
  Config.schema(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 10_080 })), name).pipe(
    Config.withDefault(fallback)
  );
const base = Container("base", { schedulingPolicy: "durable_object", context: "./agent", dockerfile: "Dockerfile" });

const api = Effect.gen(function* stack() {
  const { dev } = yield* AlchemyContext;
  const prod = !dev && (yield* Stage) === "prod";
  const sender = yield* Config.NonEmptyString("OLO_SENDER").pipe(Config.withDefault(undefined));
  const ownerKey =
    sender === undefined
      ? yield* Config.schema(Schema.Redacted(Schema.String.check(Schema.isMinLength(32))), "OLO_OWNER_KEY")
      : undefined;
  const logLevel = yield* Config.schema(
    Schema.Literals(["debug", "info", "warn", "error", "off"]),
    "OLO_LOG_LEVEL"
  ).pipe(Config.withDefault("info" as const));
  const sampling = yield* Config.schema(
    Schema.Finite.check(Schema.isBetween({ minimum: 0, maximum: 1 })),
    "OLO_TRACE_SAMPLE_RATE"
  ).pipe(Config.withDefault(1));
  const images = yield* Config.schema(
    Schema.fromJsonString(
      Schema.Record(Schema.String.check(Schema.isPattern(/^[a-z][a-z0-9-]*$/u)), Schema.NonEmptyString)
    ),
    "OLO_IMAGES"
  ).pipe(Config.withDefault({}));
  const containers = Object.entries(images).map(([name, context]) =>
    Container(name, { context, dockerfile: "Dockerfile", schedulingPolicy: "durable_object" })
  );
  const bindings = {
    SENDER: sender ?? "",
    MAIL: sender === undefined ? null : yield* Email.SendEmail("MAIL", { allowedSenderAddresses: [sender] }),
    IMAGES: ["base", ...Object.keys(images)].join(","),
    LOG_LEVEL: logLevel,
    FILES: R2.Bucket("Files"),
    FEEDBACK_DAILY_BYTES: (yield* positive("OLO_FEEDBACK_DAILY_MIB", 64)) * 1024 * 1024,
    VERSION: Workers.VersionMetadata(),
    OWNER: sender === undefined ? "local" : (yield* Config.NonEmptyString("OLO_OWNER")).trim().toLowerCase(),
    FEEDBACK_LIMIT: Workers.RateLimit("FEEDBACK_LIMIT", {
      namespaceId: 864_201,
      simple: { limit: yield* positive("OLO_FEEDBACK_PER_MINUTE", 10), period: 60 },
    }),
    Host: DurableObject("Host", { containers: [base, ...containers] }),
    Thread: DurableObject("Thread"),
    User: DurableObject("User"),
    Key: DurableObject("Key"),
    Account: DurableObject("Account"),
    OpenAI: DurableObject("OpenAI"),
  };
  return yield* Worker("Api", {
    main: "./src/index.ts",
    name: prod ? "olo" : undefined,
    assets: "./docs/dist",
    observability: {
      enabled: logLevel !== "off" || sampling > 0,
      redactQueryString: true,
      logs: { enabled: logLevel !== "off", persist: true, invocationLogs: false },
      traces: { enabled: sampling > 0, headSamplingRate: sampling, persist: true },
    },
    compatibility: { date: "2026-12-04", flags: ["nodejs_als", "global_fetch_strictly_public"] },
    env:
      ownerKey === undefined
        ? bindings
        : {
            ...bindings,
            OWNER_KEY_HASH: yield* Effect.promise(async () => await sha256(Redacted.value(ownerKey))),
          },
  });
});
export type Bindings = InferEnv<typeof api>;
export default Stack(
  "Olo",
  { providers: providers(), state: localState() },
  api.pipe(Effect.map(({ url }) => ({ url })))
);
