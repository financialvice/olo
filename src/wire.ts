import { Schema } from "effect";

export type Wire = string | number | boolean | null | undefined | readonly Wire[] | { readonly [key: string]: Wire };

const Id = { id: Schema.String };
const Launch = {
  cmd: Schema.Array(Schema.String),
  env: Schema.Record(Schema.String, Schema.String),
  cwd: Schema.String,
};
const Msg = Schema.Struct({ t: Schema.Literal("msg"), ...Id, data: Schema.String });
const Close = Schema.Struct({ t: Schema.Literal("close"), ...Id });

export const ToAgent = Schema.Union([
  Schema.Struct({ t: Schema.Literal("spawn"), ...Id, ...Launch }),
  Schema.Struct({ t: Schema.Literal("serve"), ...Id, key: Schema.String, port: Schema.Number, ...Launch }),
  Schema.Struct({ t: Schema.Literal("in"), ...Id, data: Schema.String }),
  Schema.Struct({ t: Schema.Literal("eof"), ...Id }),
  Schema.Struct({ t: Schema.Literal("kill"), ...Id }),
  Schema.Struct({ t: Schema.Literal("resume"), ...Id, from: Schema.Number }),
  Schema.Struct({ t: Schema.Literal("run"), ...Id, cmd: Schema.String, stdin: Schema.optional(Schema.String) }),
  Schema.Struct({ t: Schema.Literal("open"), ...Id, port: Schema.Number, authorization: Schema.String }),
  Msg,
  Close,
]);
export type ToAgent = typeof ToAgent.Type;

export const FromAgent = Schema.Union([
  Schema.Struct({
    t: Schema.Literal("hello"),
    cwd: Schema.String,
    home: Schema.String,
    procs: Schema.Array(Schema.Struct({ ...Id, seq: Schema.Number })),
  }),
  Schema.Struct({ t: Schema.Literal("out"), ...Id, seq: Schema.Number, data: Schema.String }),
  Schema.Struct({ t: Schema.Literal("exit"), ...Id, code: Schema.Number }),
  Schema.Struct({ t: Schema.Literal("reply"), ...Id, code: Schema.Number, out: Schema.String }),
  Msg,
  Close,
]);
export type FromAgent = typeof FromAgent.Type;
