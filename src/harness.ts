import { Data, Deferred, Effect, Schema } from "effect";

import type { Agent, Event, McpServer, McpServers, Model, Msg, Tokens } from "./api.ts";
import type { Wire } from "./wire.ts";

export class HarnessError extends Data.TaggedError("HarnessError")<{ message: string }> {}
export const harnessFailure = (message: string) => new HarnessError({ message });
type Operation = Effect.Effect<void, HarnessError>;

export interface Io {
  write: (m: Wire) => Operation;
  emit: (e: Event) => void;
  get: (key: string) => string | undefined;
  set: (key: string, value?: string) => void;
  models: (models: Array<Model>) => void;
  inFlight: () => ReadonlyArray<string>;
  ack: (key?: string | null, error?: string, native?: { id: string; text: string }) => void;
}

export type Send = Pick<Msg, "text"> & { readonly key: string };

export interface Spec {
  cmd: Array<string>;
  env: Record<string, string>;
  files?: Record<string, string>;
}

export interface Done {
  result?: string;
  error?: string | null;
  duration_ms?: number;
  cost_usd?: number;
  tokens?: Tokens;
}

export type Id = number | string;
export type Usage = Readonly<Record<string, number>>;
export const Id = Schema.Union([Schema.Number, Schema.String]);
export const Usage = Schema.Record(Schema.String, Schema.Number);
export const Count = Schema.optional(Schema.Number);
export const McpStatus = Schema.Struct({
  name: Schema.String,
  status: Schema.String,
  error: Schema.optional(Schema.NullOr(Schema.String)),
});
export type McpStatus = typeof McpStatus.Type;
export const mapMcp = <T>(servers: McpServers | undefined, fn: (s: McpServer) => T) =>
  Object.fromEntries(Object.entries(servers ?? {}).map(([name, server]) => [name, fn(server)]));
export abstract class Harness<M> {
  agent: Agent;
  readonly io: Io;
  readonly cwd: string;
  private readonly replies = new Map<Id, Deferred.Deferred<M, HarnessError> | ((m: M) => void)>();
  protected readonly jsonrpc: string | undefined = "2.0";
  readonly dedupes: boolean = true;
  next = Date.now();
  text = "";

  constructor(agent: Agent, io: Io, cwd = "") {
    this.agent = agent;
    this.io = io;
    this.cwd = cwd;
  }

  abstract cmd(home: string): Spec;
  abstract start(fresh: boolean): Operation;
  abstract apply(next: Agent): Operation;
  abstract send(m: Send): Operation;
  abstract interrupt(): Operation;
  abstract line(raw: Schema.Json): Operation;

  mcpStatus({ name, status, error }: McpStatus) {
    this.io.emit({ type: "mcp.status", server: name, status, error: error ?? null });
  }

  post = Effect.fn("Harness.post")({ self: this }, function* post(method: string, params: Wire, reply: (m: M) => void) {
    const id = this.next++;
    this.replies.set(id, reply);
    yield* this.io
      .write({ jsonrpc: this.jsonrpc, id, method, params })
      .pipe(Effect.onError(() => Effect.sync(() => this.replies.delete(id))));
  });

  ask = Effect.fn("Harness.ask")({ self: this }, function* ask(id: Id, message: Wire) {
    const reply = yield* Deferred.make<M, HarnessError>();
    this.replies.set(id, reply);
    return yield* this.io
      .write(message)
      .pipe(
        Effect.andThen(Deferred.await(reply)),
        Effect.timeoutOrElse({ duration: "60 seconds", orElse: () => harnessFailure("Harness response timed out") }),
        Effect.ensuring(Effect.sync(() => this.replies.delete(id)))
      );
  });

  rpc = Effect.fn("Harness.rpc")({ self: this }, function* rpc(method: string, params: Wire) {
    const id = this.next++;
    return yield* this.ask(id, { jsonrpc: this.jsonrpc, id, method, params });
  });

  disconnect() {
    for (const reply of this.replies.values()) {
      if (typeof reply !== "function") Deferred.doneUnsafe(reply, harnessFailure("Harness disconnected"));
    }
    this.replies.clear();
  }

  resolve(id: Id, m: M) {
    const reply = this.replies.get(id);
    if (typeof reply === "function") reply(m);
    else if (reply) Deferred.doneUnsafe(reply, Effect.succeed(m));
    this.replies.delete(id);
  }

  get running() {
    return this.io.get("turn") !== undefined;
  }

  begin(turn = "") {
    if (this.running) return;
    this.io.set("started", String(Date.now()));
    this.io.set("first");
    this.text = "";
    this.io.set("turn", turn);
    this.io.emit({ type: "turn.started" });
  }

  recover(fresh: boolean) {
    if (fresh) this.complete({ error: "harness restarted" });
  }

  markFirst() {
    if (this.running && this.io.get("first") === undefined) this.io.set("first", String(Date.now()));
  }

  stop = Effect.fn("Harness.stop")({ self: this }, function* stop() {
    if (!this.running || this.io.get("stopped") !== undefined) return;
    yield* this.interrupt();
    this.io.set("stopped", "1");
  });

  complete(d: Done) {
    if (!this.running) return;
    const error = this.io.get("stopped") === undefined ? (d.error ?? null) : "interrupted";
    const started = Number(this.io.get("started") ?? Date.now());
    const first = this.io.get("first");
    this.io.set("stopped");
    this.io.set("turn");
    this.io.emit({
      type: "turn.completed",
      result: error === null ? (d.result ?? this.text) : null,
      error,
      duration_ms: d.duration_ms ?? Date.now() - started,
      ttft_ms: first === undefined ? null : Number(first) - started,
      cost_usd: d.cost_usd ?? null,
      tokens: d.tokens ?? null,
    });
  }
}
