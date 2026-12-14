import type { ClientRequest, ServerNotification, ServerRequest } from "../agent/dist/codex/index.ts";
import type { Results } from "../agent/dist/codex/methods.ts";

export type { v2 } from "../agent/dist/codex/index.ts";

/** Olo manages the connection, credentials and lifecycle of the attached thread. */
export const reserved = [
  "initialize",
  "getAuthStatus",
  "userVerification/enroll",
  "userVerification/delete",
  "userVerification/verify",
  "userVerification/cancel",
  "account/login/start",
  "account/login/cancel",
  "account/logout",
  "account/gatewayOAuth/read",
  "account/gatewayOAuth/login",
  "account/gatewayOAuth/cancel",
  "account/bedrock/setup",
  "account/gcp/setup",
  "accountSession/switch",
  "thread/start",
  "thread/resume",
  "thread/fork",
  "thread/archive",
  "thread/unarchive",
  "thread/delete",
  "thread/unsubscribe",
] as const satisfies ReadonlyArray<ClientRequest["method"]>;

export const refresh = "account/chatgptAuthTokens/refresh";

/** Convert ts-rs bigint fields to JSON numbers. */
export type JsonWire<T> = T extends bigint ? number : T extends object ? { [K in keyof T]: JsonWire<T[K]> } : T;
export type Method = Exclude<ClientRequest["method"], (typeof reserved)[number]>;
type Unscope<P> = P extends object ? Omit<P, "threadId"> : P;
export type Params<M extends Method> = JsonWire<Unscope<Extract<ClientRequest, { method: M }>["params"]>>;
export type Request = {
  [M in Method]: { id: number | string; method: M } & (undefined extends Params<M>
    ? { params?: Params<M> }
    : { params: Params<M> });
}[Method];
export type Result<M extends Method> = JsonWire<Results[M]>;
export type Reply<M extends Method = Method> = { id: number | string } & (
  | { result: Result<M> }
  | { error: { code: number; message: string; data?: unknown } }
);
export type Incoming = Reply | JsonWire<ServerNotification | Exclude<ServerRequest, { method: typeof refresh }>>;
