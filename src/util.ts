import { Effect, identity, Schema } from "effect";

export const attempt = <A>(run: (signal: AbortSignal) => PromiseLike<A>) =>
  Effect.tryPromise({ try: run, catch: identity });
const enc = new TextEncoder();

export const transient = Schema.is(
  Schema.Struct({ retryable: Schema.Literal(true), overloaded: Schema.optional(Schema.Literal(false)) })
);
export const scoped = (user: string, id: string) => `${user}:${id}`;
export const quote = (s: string) => `'${s.replaceAll("'", String.raw`'\''`)}'`;
export const write = (path: string) => {
  const parent = path.slice(0, path.lastIndexOf("/") + 1);
  return `${parent ? `mkdir -p -- ${quote(parent)} && ` : ""}cat > ${quote(path)}`;
};
export const sha256 = async (s: string | BufferSource) =>
  new Uint8Array(await crypto.subtle.digest("SHA-256", typeof s === "string" ? enc.encode(s) : s)).toHex();
export const uuid = (h: string) =>
  `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`;
