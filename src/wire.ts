import { Schema } from "effect";

export const VERSION = 2;

export type Wire =
  | string
  | number
  | boolean
  | null
  | undefined
  | ReadonlyArray<Wire>
  | { readonly [key: string]: Wire };

const Id = { id: Schema.String };
const Launch = {
  cmd: Schema.Array(Schema.String),
  env: Schema.Record(Schema.String, Schema.String),
  cwd: Schema.String,
};
const Msg = Schema.Struct({ t: Schema.Literal("msg"), ...Id, data: Schema.String });
const Close = Schema.Struct({ t: Schema.Literal("close"), ...Id, code: Schema.optional(Schema.Number) });

export const ToAgent = Schema.Union([
  Schema.Struct({
    t: Schema.Literal("serve"),
    ...Id,
    key: Schema.String,
    port: Schema.optional(Schema.Number),
    token: Schema.optional(Schema.String),
    ...Launch,
  }),
  Schema.Struct({ t: Schema.Literal("kill"), ...Id }),
  Schema.Struct({ t: Schema.Literal("run"), ...Id, cmd: Schema.String, stdin: Schema.optional(Schema.String) }),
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
    v: Schema.optional(Schema.Number),
  }),
  Schema.Struct({ t: Schema.Literal("reply"), ...Id, code: Schema.Number, out: Schema.String }),
  Msg,
  Close,
]);
export type FromAgent = typeof FromAgent.Type;

export const Write = Schema.Struct({ k: Schema.optional(Schema.String), d: Schema.String });
