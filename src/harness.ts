import { Schema } from "effect";

import type { Agent, Decision, Event, HookCall, HookOn, McpServer, McpServers, Model, Msg, Tokens } from "./api.ts";
import type { Wire } from "./wire.ts";

export interface Io {
  write: (m: Wire) => Promise<void>;
  emit: (e: Event) => void;
  get: (key: string) => string | undefined;
  set: (key: string, value?: string) => void;
  hookCommand: (index: number) => string;
  models: (models: Array<Model>) => void;
  ack: (key?: string | null) => void;
}

export type Send = Msg & { readonly key: string };

export interface Hooks {
  call: (on: HookOn, native: Schema.Json) => HookCall | null;
  output: (on: HookOn, d: Decision, native: Schema.Json) => Wire;
}

export interface Launch {
  home: string;
  port: number;
  hash: string;
}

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
export const same = (a?: McpServers, b?: McpServers) => JSON.stringify(a) === JSON.stringify(b);
export const mapMcp = <T>(servers: McpServers | undefined, fn: (s: McpServer) => T) =>
  Object.fromEntries(Object.entries(servers ?? {}).map(([name, server]) => [name, fn(server)]));
const TOOL_HOOKS = new Set<HookOn>(["tool.before", "tool.after"]);

export const HOOK_EVENTS = {
  start: "SessionStart",
  prompt: "UserPromptSubmit",
  "tool.before": "PreToolUse",
  "tool.after": "PostToolUse",
  stop: "Stop",
} as const;

const decodeHook = Schema.decodeUnknownSync(
  Schema.Struct({
    tool_name: Schema.optional(Schema.String),
    tool_input: Schema.optional(Schema.Record(Schema.String, Schema.Json)),
    prompt: Schema.optional(Schema.String),
  })
);

const hookCall = (native: Schema.Json) => {
  const h = decodeHook(native);
  const tool = h.tool_name === undefined ? undefined : { name: h.tool_name, input: h.tool_input };
  return { tool, prompt: h.prompt } satisfies HookCall;
};

const hookOutput = (on: HookOn, d: Decision) => {
  if (on === "stop") return d.continue === undefined ? {} : { decision: "block", reason: d.continue };
  if (d.deny !== undefined && on !== "tool.before") return { decision: "block", reason: d.deny };
  const permissionDecision = d.deny === undefined ? undefined : "deny";
  return {
    hookSpecificOutput: {
      hookEventName: HOOK_EVENTS[on],
      additionalContext: d.context,
      permissionDecision: d.input === undefined ? permissionDecision : "allow",
      permissionDecisionReason: d.deny,
      updatedInput: d.input,
    },
  };
};

export abstract class Harness<M> {
  agent: Agent;
  readonly io: Io;
  readonly cwd: string;
  readonly pending = new Map<Id, (m: M) => void>();
  protected readonly jsonrpc: string | undefined = "2.0";
  readonly socket: boolean = false;
  readonly dedupes: boolean = true;
  next = Date.now();
  running = false;
  stopped = false;
  started = 0;
  first = 0;
  text = "";
  hooks: Hooks = { call: (_on, native) => hookCall(native), output: (on, d) => hookOutput(on, d) };

  constructor(agent: Agent, io: Io, cwd = "") {
    this.agent = agent;
    this.io = io;
    this.cwd = cwd;
  }

  abstract cmd(l: Launch): Spec;
  abstract start(fresh: boolean): Promise<void>;
  abstract apply(next: Agent): Promise<void>;
  abstract send(m: Send): Promise<void>;
  abstract interrupt(): Promise<void>;
  abstract line(raw: Schema.Json): Promise<void> | void;

  nativeHooks(names: Readonly<Record<HookOn, string>>, flat = false) {
    const out: Record<string, Array<Wire>> = {};
    for (const [i, h] of (this.agent.hooks ?? []).entries()) {
      const handler = { type: "command", command: this.io.hookCommand(i), timeout: h.timeout ?? 30 };
      const name = names[h.on];
      out[name] = [
        ...(out[name] ?? []),
        flat && !TOOL_HOOKS.has(h.on) ? handler : { matcher: h.match, hooks: [handler] },
      ];
    }
    return out;
  }

  mcpStatus({ name, status, error }: McpStatus) {
    this.io.emit({ type: "mcp.status", server: name, status, error: error ?? null });
  }

  async post(method: string, params: Wire, reply: (m: M) => void, id: Id = this.next++) {
    this.pending.set(id, reply);
    await this.io.write({ jsonrpc: this.jsonrpc, id, method, params });
  }

  async rpc(method: string, params: Wire) {
    const { promise, resolve } = Promise.withResolvers<M>();
    await this.post(method, params, resolve);
    return await promise;
  }

  resolve(id: Id, m: M) {
    this.pending.get(id)?.(m);
    this.pending.delete(id);
  }

  begin(turn = "") {
    if (this.running) return;
    this.running = true;
    this.started = Date.now();
    this.first = 0;
    this.text = "";
    this.io.set("turn", turn);
    this.io.emit({ type: "turn.started" });
  }

  adopt() {
    this.running = true;
    this.started = Date.now();
    this.first = -1;
  }

  recover(fresh: boolean) {
    if (this.io.get("turn") === undefined) return;
    this.adopt();
    if (fresh) this.complete({ error: "harness restarted" });
  }

  markFirst() {
    if (this.running && this.first === 0) this.first = Date.now();
  }

  async stop() {
    if (this.running) this.stopped = true;
    await this.interrupt();
  }

  complete(d: Done) {
    if (!this.running) return;
    const error = this.stopped ? "interrupted" : (d.error ?? null);
    this.io.set("turn");
    this.io.emit({
      type: "turn.completed",
      result: error === null ? (d.result ?? this.text) : null,
      error,
      duration_ms: d.duration_ms ?? Date.now() - this.started,
      ttft_ms: this.first > 0 ? this.first - this.started : null,
      cost_usd: d.cost_usd ?? null,
      tokens: d.tokens ?? null,
    });
    this.running = false;
    this.stopped = false;
    this.io.emit({ type: "session.idle" });
  }
}
