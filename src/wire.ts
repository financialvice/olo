import { Schema } from "effect";

export const VERSION = 5;
export const PING_MS = 5000;
export const EXITED = 4002;
export const OVERSIZE = 4009;
export const tooLarge = "Output exceeded the 32 MiB WebSocket limit. Use files for large results.";

export type Transfer =
  | { base?: string }
  | { read: Array<[path: string, hash?: string]> }
  | { range: [path: string, start: number, end: number] }
  | { write: Array<{ path: string; mode: number; link?: string; data?: string; append?: boolean }> };

export type Wire =
  | string
  | number
  | boolean
  | null
  | undefined
  | ReadonlyArray<Wire>
  | { readonly [key: string]: Wire };

const dimension = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_535 }));
const Size = Schema.Struct({ cols: dimension, rows: dimension });
export const CliStart = Schema.Struct({
  args: Schema.Array(Schema.String),
  cwd: Schema.optional(Schema.String),
  tty: Schema.optional(Size),
});
export const CliInput = Schema.Union([
  Size,
  Schema.Struct({ stdin: Schema.String }),
  Schema.Struct({ eof: Schema.Literal(true) }),
]);
export const CliOutput = Schema.Union([
  Schema.Struct({ ready: Schema.Literal(true) }),
  Schema.Struct({ stdout: Schema.String }),
  Schema.Struct({ stderr: Schema.String }),
  Schema.Struct({ exit: Schema.Int }),
  Schema.Struct({ error: Schema.String }),
]);

const Id = { id: Schema.String };
const Launch = {
  cmd: Schema.Array(Schema.String),
  env: Schema.StructWithRest(Schema.Struct({ HOME: Schema.String }), [Schema.Record(Schema.String, Schema.String)]),
  cwd: Schema.String,
};
const Msg = Schema.Struct({ t: Schema.Literal("msg"), ...Id, data: Schema.String });
const Close = Schema.Struct({ t: Schema.Literal("close"), ...Id, code: Schema.optional(Schema.Number) });

export const ToAgent = Schema.Union([
  Schema.Struct({ t: Schema.Literal("install"), ...Id, name: Schema.String }),
  Schema.Struct({ t: Schema.Literal("cli"), ...Id, ...Launch, tty: Schema.optional(Size) }),
  Schema.Struct({
    t: Schema.Literal("serve"),
    ...Id,
    key: Schema.String,
    ...Launch,
  }),
  Schema.Struct({ t: Schema.Literal("kill"), ...Id }),
  Schema.Struct({
    t: Schema.Literal("run"),
    ...Id,
    cwd: Schema.optional(Schema.String),
    cmd: Schema.String,
    stdin: Schema.optional(Schema.String),
  }),
  Schema.Struct({ t: Schema.Literal("attach"), ...Id, key: Schema.String, from: Schema.Number }),
  Schema.Struct({ t: Schema.Literal("trim"), ...Id, upTo: Schema.Number }),
  Msg,
  Close,
]);
export type ToAgent = typeof ToAgent.Type;

export const FromAgent = Schema.Union([
  Schema.Struct({
    t: Schema.Literal("hello"),
    cwd: Schema.String,
    home: Schema.String,
    hostname: Schema.String,
    platform: Schema.optional(Schema.String),
    arch: Schema.optional(Schema.String),
    v: Schema.optional(Schema.Number),
    missing: Schema.optional(Schema.Array(Schema.String)),
  }),
  Schema.Struct({ t: Schema.Literal("reply"), ...Id, code: Schema.Number, out: Schema.String }),
  Msg,
  Close,
]);
export type FromAgent = typeof FromAgent.Type;

export const Write = Schema.Struct({ k: Schema.optional(Schema.String), d: Schema.String });
