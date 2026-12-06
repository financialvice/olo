import { Schema } from "effect";

export const Strings = Schema.Record(Schema.String, Schema.String);
const Seconds = Schema.optional(Schema.Number);

export const McpServer = Schema.Union([
  Schema.Struct({ url: Schema.String, headers: Schema.optional(Strings), timeout: Seconds }),
  Schema.Struct({
    command: Schema.String,
    args: Schema.optional(Schema.Array(Schema.String)),
    env: Schema.optional(Strings),
    timeout: Seconds,
  }),
]);
export type McpServer = typeof McpServer.Type;
export const McpServers = Schema.Record(Schema.String, McpServer);
export type McpServers = typeof McpServers.Type;

export const HookOn = Schema.Literals(["start", "prompt", "tool.before", "tool.after", "stop"]);
export type HookOn = typeof HookOn.Type;
export const Hook = Schema.Struct({
  on: HookOn,
  url: Schema.String,
  headers: Schema.optional(Strings),
  match: Schema.optional(Schema.String),
  timeout: Seconds,
});
export type Hook = typeof Hook.Type;
export const Decision = Schema.Struct({
  deny: Schema.optional(Schema.String),
  context: Schema.optional(Schema.String),
  input: Schema.optional(Schema.Record(Schema.String, Schema.Json)),
  continue: Schema.optional(Schema.String),
});
export type Decision = typeof Decision.Type;

const Live = {
  model: Schema.optional(Schema.String),
  effort: Schema.optional(Schema.String),
  mcp: Schema.optional(McpServers),
};
export const HarnessName = Schema.Literals(["claude", "codex", "agy"]);
export type HarnessName = typeof HarnessName.Type;
export const Agent = Schema.Struct({
  harness: HarnessName,
  ...Live,
  system: Schema.optional(Schema.String),
  hooks: Schema.optional(Schema.Array(Hook)),
});
export type Agent = typeof Agent.Type;
export const AgentPatch = Schema.Struct(Live);
export type AgentPatch = typeof AgentPatch.Type;

export const Msg = Schema.Struct({
  text: Schema.String,
  priority: Schema.optional(Schema.Literals(["now", "next", "later"])),
  id: Schema.optional(Schema.String),
});
export type Msg = typeof Msg.Type;

export const Cred = Schema.Struct({
  harness: Schema.optional(HarnessName),
  env: Schema.optional(Strings),
  files: Schema.optional(Strings),
  refresh: Schema.optional(Schema.Literal("codex")),
});
export type Cred = typeof Cred.Type;

export const Kind = Schema.Literals(["container", "remote"]);
export type Kind = typeof Kind.Type;
export const NewWorkspace = Schema.Struct({ from: Schema.optional(Schema.String), kind: Schema.optional(Kind) });
export const NewSession = Schema.Struct({
  workspace: Schema.optional(Schema.String),
  agent: Agent,
  account: Schema.String,
  input: Schema.optional(Schema.String),
});
export type NewSession = typeof NewSession.Type;
export const NewKey = Schema.Struct({ name: Schema.optional(Schema.String) });
export const Exec = Schema.Struct({ cmd: Schema.String, id: Schema.optional(Schema.String) });
export const Restart = Schema.Struct({ account: Schema.optional(Schema.String) });

export interface Model {
  id: string;
  name: string;
  efforts: ReadonlyArray<string>;
  default?: boolean;
  effort?: string;
}

export interface Tokens {
  input: number;
  output: number;
  cache_read: number;
  cache_write: number;
}

export interface HookCall {
  tool?: { name: string; input?: Readonly<Record<string, Schema.Json>> };
  prompt?: string;
}

export type Event =
  | { type: "session.created"; id: string; workspace: string; agent: Agent; account: string }
  | ({ type: "message" } & Msg)
  | { type: "workspace.ready"; ms: number }
  | { type: "workspace.disconnected" }
  | { type: "workspace.reconnected" }
  | {
      type: "agent.ready";
      runtime: string;
      provider: string;
      model: string | null;
      startup_ms: number;
      resumed: boolean;
    }
  | { type: "agent.updated"; agent: Agent; ms: number }
  | { type: "agent.output"; message: Schema.Json }
  | { type: "agent.stdout"; line: string }
  | { type: "agent.exited"; reason: string }
  | { type: "mcp.status"; server: string; status: string; error: string | null }
  | ({ type: "hook"; on: HookOn; decision: Decision; error: string | null; ms: number } & HookCall)
  | { type: "turn.started" }
  | {
      type: "turn.completed";
      result: string | null;
      error: string | null;
      duration_ms: number;
      ttft_ms: number | null;
      cost_usd: number | null;
      tokens: Tokens | null;
    }
  | { type: "session.idle" }
  | { type: "session.error"; message: string }
  | { type: "session.ended" };
