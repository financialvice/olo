import { Schema } from "effect";

export type Wire = string | number | boolean | null | undefined | readonly Wire[] | { readonly [key: string]: Wire };

const Strings = Schema.Record(Schema.String, Schema.String);
const Seconds = Schema.optional(Schema.Number);
const McpServer = Schema.Union([
  Schema.Struct({ url: Schema.String, headers: Schema.optional(Strings), timeout: Seconds }),
  Schema.Struct({
    command: Schema.String,
    args: Schema.optional(Schema.Array(Schema.String)),
    env: Schema.optional(Strings),
    timeout: Seconds,
  }),
]);
type McpServer = typeof McpServer.Type;
const McpServers = Schema.Record(Schema.String, McpServer);
type McpServers = typeof McpServers.Type;

const HookOn = Schema.Literals(["start", "prompt", "tool.before", "tool.after", "stop"]);
export type HookOn = typeof HookOn.Type;
const Hook = Schema.Struct({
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
export const Agent = Schema.Struct({
  harness: Schema.Literals(["claude", "codex", "agy"]),
  ...Live,
  system: Schema.optional(Schema.String),
  hooks: Schema.optional(Schema.Array(Hook)),
});
export type Agent = typeof Agent.Type;
export const AgentPatch = Schema.Struct(Live);

export const Msg = Schema.Struct({
  text: Schema.String,
  priority: Schema.optional(Schema.Literals(["now", "next", "later"])),
  id: Schema.optional(Schema.String),
});
export type Msg = typeof Msg.Type;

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
  | { type: "session.created"; id: string; workspace: string; agent: Agent }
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

export interface Io {
  write: (m: Wire) => Promise<void>;
  emit: (e: Event) => void;
  get: (key: string) => string | undefined;
  set: (key: string, value?: string) => void;
  hookCommand: (index: number) => string;
}

export interface Spec {
  cmd: string[];
  env: Record<string, string>;
  files?: Record<string, string>;
}

export interface Serve {
  host: string;
  port: number;
  hash: string;
}

interface Done {
  result?: string;
  error?: string | null;
  duration_ms?: number;
  cost_usd?: number;
  tokens?: Tokens;
}

export const retry = async <T>(
  fn: (attempt: number) => T | Promise<T>,
  times: number,
  delayMs: number,
  attempt = 0
): Promise<T> => {
  try {
    return await fn(attempt);
  } catch (error) {
    if (attempt + 1 >= times) throw error;
    await scheduler.wait(delayMs);
    return await retry(fn, times, delayMs, attempt + 1);
  }
};

type Id = number | string;
type Usage = Readonly<Record<string, number>>;

const Id = Schema.Union([Schema.Number, Schema.String]);
const Usage = Schema.Record(Schema.String, Schema.Number);
const Count = Schema.optional(Schema.Number);
const McpStatus = Schema.Struct({
  name: Schema.String,
  status: Schema.String,
  error: Schema.optional(Schema.NullOr(Schema.String)),
});
type McpStatus = typeof McpStatus.Type;
const same = (a?: McpServers, b?: McpServers) => JSON.stringify(a) === JSON.stringify(b);
const mapMcp = <T>(servers: McpServers | undefined, fn: (s: McpServer) => T) =>
  Object.fromEntries(Object.entries(servers ?? {}).map(([name, server]) => [name, fn(server)]));

const CLAUDE_HOOKS = {
  start: "SessionStart",
  prompt: "UserPromptSubmit",
  "tool.before": "PreToolUse",
  "tool.after": "PostToolUse",
  stop: "Stop",
} as const;
const AGY_HOOKS = { ...CLAUDE_HOOKS, start: "PreInvocation", prompt: "PreInvocation" } as const;
const TOOL_HOOKS = new Set<HookOn>(["tool.before", "tool.after"]);
const decodeClaudeHook = Schema.decodeUnknownSync(
  Schema.Struct({
    tool_name: Schema.optional(Schema.String),
    tool_input: Schema.optional(Schema.Record(Schema.String, Schema.Json)),
    prompt: Schema.optional(Schema.String),
  })
);
const claudeHookCall = (native: Schema.Json) => {
  const h = decodeClaudeHook(native);
  const tool = h.tool_name === undefined ? undefined : { name: h.tool_name, input: h.tool_input };
  return { tool, prompt: h.prompt } satisfies HookCall;
};
const claudeHookOutput = (on: HookOn, d: Decision) => {
  if (on === "stop") return d.continue === undefined ? {} : { decision: "block", reason: d.continue };
  if (d.deny !== undefined && on !== "tool.before") return { decision: "block", reason: d.deny };
  const permissionDecision = d.deny === undefined ? undefined : "deny";
  return {
    hookSpecificOutput: {
      hookEventName: CLAUDE_HOOKS[on],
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
  readonly pending = new Map<Id, (m: M) => void>();
  protected readonly jsonrpc: string | undefined = "2.0";
  readonly socket: boolean = false;
  cwd = "/workspace";
  next = 1;
  running = false;
  stopped = false;
  started = 0;
  first = 0;
  text = "";

  constructor(agent: Agent, io: Io) {
    this.agent = agent;
    this.io = io;
  }

  abstract cmd(home: string, serve: Serve): Spec;
  abstract start(fresh: boolean): Promise<void>;
  abstract apply(next: Agent): Promise<void>;
  abstract send(m: Msg): Promise<void>;
  abstract interrupt(): Promise<void>;
  abstract line(raw: Schema.Json): Promise<void> | void;
  abstract hookCall(on: HookOn, native: Schema.Json): HookCall | null;
  abstract hookOutput(on: HookOn, d: Decision, native: Schema.Json): Wire;

  nativeHooks(names: Readonly<Record<HookOn, string>>, flat = false) {
    const out: Record<string, Wire[]> = {};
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

  async post(method: string, params: Wire, reply: (m: M) => void) {
    const id = this.next++;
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

  begin() {
    if (this.running) return;
    this.running = true;
    this.started = Date.now();
    this.first = 0;
    this.text = "";
    this.io.emit({ type: "turn.started" });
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

const ClaudeOut = Schema.Struct({
  type: Schema.String,
  subtype: Schema.optional(Schema.String),
  session_id: Schema.optional(Schema.String),
  request_id: Schema.optional(Schema.String),
  request: Schema.optional(Schema.Struct({ subtype: Schema.String })),
  response: Schema.optional(
    Schema.Struct({
      request_id: Schema.String,
      subtype: Schema.optional(Schema.String),
      error: Schema.optional(Schema.String),
      response: Schema.optional(Schema.Struct({ mcpServers: Schema.optional(Schema.Array(McpStatus)) })),
    })
  ),
  result: Schema.optional(Schema.String),
  is_error: Schema.optional(Schema.Boolean),
  duration_ms: Schema.optional(Schema.Number),
  total_cost_usd: Schema.optional(Schema.Number),
  usage: Schema.optional(
    Schema.Struct({
      input_tokens: Count,
      output_tokens: Count,
      cache_read_input_tokens: Count,
      cache_creation_input_tokens: Count,
    })
  ),
});
type ClaudeOut = typeof ClaudeOut.Type;
const decodeClaude = Schema.decodeUnknownSync(ClaudeOut);
const opt = (flag: string, v?: string) => (v === undefined ? [] : [flag, v]);
const ms = (seconds?: number) => (seconds === undefined ? undefined : seconds * 1000);
const claudeMcp = (servers?: McpServers) =>
  mapMcp(servers, (s) =>
    "url" in s
      ? { type: "http", url: s.url, headers: s.headers, timeout: ms(s.timeout) }
      : { type: "stdio", command: s.command, args: s.args, env: s.env, timeout: ms(s.timeout) }
  );

class Claude extends Harness<ClaudeOut> {
  override cmd() {
    const { model, effort, system, hooks = [] } = this.agent;
    const settings = hooks.length === 0 ? undefined : JSON.stringify({ hooks: this.nativeHooks(CLAUDE_HOOKS) });
    const base = ["claude", "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"];
    return {
      cmd: [
        ...base,
        "--permission-mode",
        "bypassPermissions",
        ...opt("--model", model),
        ...opt("--effort", effort),
        ...opt("--append-system-prompt", system),
        ...opt("--resume", this.io.get("id")),
        ...opt("--settings", settings),
      ],
      env: { IS_SANDBOX: "1" },
    };
  }

  override hookCall(_on: HookOn, native: Schema.Json) {
    return claudeHookCall(native);
  }

  override hookOutput(on: HookOn, d: Decision) {
    return claudeHookOutput(on, d);
  }

  async control(request: Wire) {
    const id = `c${this.next++}`;
    const { promise, resolve } = Promise.withResolvers<ClaudeOut>();
    this.pending.set(id, resolve);
    await this.io.write({ type: "control_request", request_id: id, request });
    const { response: r } = await promise;
    if (r?.subtype === "error") throw new Error(`${JSON.stringify(request)}: ${r.error ?? "failed"}`);
    return r?.response;
  }

  async onControl(m: ClaudeOut) {
    const { response: r, request_id, request } = m;
    if (r) return this.resolve(r.request_id, m);
    if (request_id === undefined || request === undefined) return;
    const response =
      request.subtype === "elicitation"
        ? { subtype: "success", request_id, response: { action: "decline" } }
        : { subtype: "error", request_id, error: `unsupported: ${request.subtype}` };
    await this.io.write({ type: "control_response", response });
  }

  async servers(mcp?: McpServers) {
    await this.control({ subtype: "mcp_set_servers", servers: claudeMcp(mcp) });
    const r = await this.control({ subtype: "mcp_status" });
    for (const s of r?.mcpServers ?? []) this.mcpStatus(s);
  }

  async start() {
    const t = Date.now();
    await this.control({ subtype: "initialize" });
    if (this.agent.mcp) await this.servers(this.agent.mcp);
    this.io.emit({
      type: "agent.ready",
      runtime: "claude-code",
      provider: "anthropic",
      model: this.agent.model ?? null,
      startup_ms: Date.now() - t,
      resumed: this.io.get("id") !== undefined,
    });
  }

  async apply(next: Agent) {
    const { model, effort, mcp } = this.agent;
    if (next.model !== model) await this.control({ subtype: "set_model", model: next.model });
    if (next.effort !== effort) {
      await this.control({ subtype: "apply_flag_settings", settings: { effortLevel: next.effort } });
    }
    if (!same(next.mcp, mcp)) await this.servers(next.mcp);
  }

  async send(m: Msg) {
    const message = { role: "user", content: m.text };
    await this.io.write({ type: "user", message, parent_tool_use_id: null, priority: m.priority });
    this.begin();
  }

  async interrupt() {
    await this.io.write({
      type: "control_request",
      request_id: `c${this.next++}`,
      request: { subtype: "interrupt" },
    });
  }

  async line(raw: Schema.Json) {
    const m = decodeClaude(raw);
    if (m.type.startsWith("control_")) return await this.onControl(m);
    if (m.type === "system" && m.subtype === "init" && m.session_id !== undefined) {
      this.io.set("id", m.session_id);
      return this.begin();
    }
    if (m.type === "assistant") this.markFirst();
    if (m.type === "result") {
      const u = m.usage;
      return this.complete({
        result: m.result,
        error: m.is_error === true ? (m.result ?? m.subtype) : null,
        duration_ms: m.duration_ms,
        cost_usd: m.total_cost_usd,
        tokens: {
          input: u?.input_tokens ?? 0,
          output: u?.output_tokens ?? 0,
          cache_read: u?.cache_read_input_tokens ?? 0,
          cache_write: u?.cache_creation_input_tokens ?? 0,
        },
      });
    }
    if (m.type === "stream_event" || m.type === "rate_limit_event") return;
    this.io.emit({ type: "agent.output", message: raw });
  }
}

const CodexTurn = Schema.Struct({
  id: Schema.String,
  status: Schema.String,
  durationMs: Schema.optional(Schema.NullOr(Schema.Number)),
  error: Schema.optional(Schema.NullOr(Schema.Struct({ message: Schema.String }))),
  items: Schema.optional(
    Schema.Array(Schema.Struct({ type: Schema.String, text: Schema.optional(Schema.NullOr(Schema.String)) }))
  ),
});
type CodexTurn = typeof CodexTurn.Type;
const CodexOut = Schema.Struct({
  id: Schema.optional(Id),
  method: Schema.optional(Schema.String),
  error: Schema.optional(Schema.Json),
  result: Schema.optional(
    Schema.Struct({
      thread: Schema.optional(Schema.Struct({ id: Schema.String, turns: Schema.optional(Schema.Array(CodexTurn)) })),
      model: Schema.optional(Schema.NullOr(Schema.String)),
    })
  ),
  params: Schema.optional(
    Schema.Struct({
      turn: Schema.optional(CodexTurn),
      item: Schema.optional(
        Schema.Struct({ type: Schema.String, text: Schema.optional(Schema.NullOr(Schema.String)) })
      ),
      tokenUsage: Schema.optional(Schema.Struct({ total: Usage })),
    })
  ),
});
type CodexOut = typeof CodexOut.Type;
const decodeCodex = Schema.decodeUnknownSync(CodexOut);
const decodeMcpStatus = Schema.decodeUnknownSync(
  Schema.Struct({ params: Schema.Struct({ ...McpStatus.fields, durationMs: Schema.NullOr(Schema.Number) }) })
);
const codexMcp = (servers?: McpServers) =>
  mapMcp(servers, (s) =>
    "url" in s
      ? { url: s.url, http_headers: s.headers, tool_timeout_sec: s.timeout }
      : { command: s.command, args: s.args, env: s.env, tool_timeout_sec: s.timeout }
  );

const CODEX_CONFIG = [
  'approval_policy="never"',
  'sandbox_mode="danger-full-access"',
  'cli_auth_credentials_store="file"',
  "check_for_update_on_startup=false",
  'history.persistence="none"',
  "analytics.enabled=false",
  "feedback.enabled=false",
];

class Codex extends Harness<CodexOut> {
  protected override readonly jsonrpc = undefined;
  override readonly socket: boolean = true;
  turn: string | undefined;
  base: Usage = {};
  total: Usage = {};

  override cmd(home: string, { host, port, hash }: Serve) {
    const listen = ["--listen", `ws://${host}:${port}`, "--ws-auth", "capability-token", "--ws-token-sha256", hash];
    return {
      cmd: ["codex", ...CODEX_CONFIG.flatMap((v) => ["-c", v]), "app-server", ...listen],
      env: { CODEX_HOME: `${home}/.codex` },
    };
  }

  override hookCall(_on: HookOn, native: Schema.Json) {
    return claudeHookCall(native);
  }

  override hookOutput(on: HookOn, d: Decision) {
    return claudeHookOutput(on, d);
  }

  config() {
    return this.agent.hooks === undefined
      ? undefined
      : { bypass_hook_trust: true, hooks: this.nativeHooks(CLAUDE_HOOKS) };
  }

  async servers(mcp?: McpServers) {
    const edit = { keyPath: "mcp_servers", value: codexMcp(mcp), mergeStrategy: "replace" };
    const w = await this.rpc("config/batchWrite", { edits: [edit], reloadUserConfig: true });
    const r = w.error === undefined ? await this.rpc("config/mcpServer/reload", undefined) : w;
    if (r.error !== undefined) throw new Error(`mcp: ${JSON.stringify(r.error)}`);
  }

  async start(fresh: boolean) {
    const t = Date.now();
    const init = await this.rpc("initialize", {
      clientInfo: { name: "olo", version: "0" },
      capabilities: { experimentalApi: true },
    });
    if (init.error !== undefined) throw new Error(`initialize: ${JSON.stringify(init.error)}`);
    await this.io.write({ method: "initialized" });
    const threadId = this.io.get("id");
    const { model, system } = this.agent;
    const config = this.config();
    const resumed = threadId === undefined ? undefined : await this.rpc("thread/resume", { threadId, config });
    if (resumed?.error !== undefined) this.io.emit({ type: "session.error", message: JSON.stringify(resumed.error) });
    const r =
      resumed?.result?.thread === undefined
        ? await this.rpc("thread/start", {
            model,
            cwd: this.cwd,
            approvalPolicy: "never",
            sandbox: "danger-full-access",
            developerInstructions: system,
            config,
          })
        : resumed;
    if (!r.result?.thread) throw new Error(`thread: ${JSON.stringify(r.error ?? null)}`);
    this.io.set("id", r.result.thread.id);
    this.reconcile(r.result.thread.turns ?? [], fresh);
    if (this.agent.mcp !== undefined && !this.running) await this.servers(this.agent.mcp);
    this.io.emit({
      type: "agent.ready",
      runtime: "codex",
      provider: "openai",
      model: r.result.model ?? model ?? null,
      startup_ms: Date.now() - t,
      resumed: r === resumed,
    });
  }

  reconcile(turns: readonly CodexTurn[], fresh: boolean) {
    const id = this.io.get("turn");
    if (id === undefined) return;
    const last = turns.at(-1)?.id === id ? turns.at(-1) : undefined;
    this.turn = id;
    this.running = true;
    this.started = Date.now();
    this.first = -1;
    const done = fresh || last === undefined ? { id, status: "harness restarted" } : last;
    if (done.status === "inProgress") return;
    this.text = last?.items?.findLast((i) => i.type === "agentMessage")?.text ?? "";
    this.finish(done);
  }

  async apply(next: Agent) {
    if (!same(next.mcp, this.agent.mcp)) await this.servers(next.mcp);
  }

  async send(m: Msg) {
    const threadId = this.io.get("id");
    const input = [{ type: "text", text: m.text }];
    if (this.turn !== undefined && m.priority === "now") await this.interrupt();
    const { model, effort } = this.agent;
    const r =
      this.turn !== undefined && m.priority === "later"
        ? await this.rpc("thread/queue/add", { threadId, clientUserMessageId: m.id ?? crypto.randomUUID(), input })
        : await this.rpc("turn/start", { threadId, input, model, effort });
    if (r.error !== undefined) this.io.emit({ type: "session.error", message: JSON.stringify(r.error) });
  }

  async interrupt() {
    if (this.turn !== undefined) await this.rpc("turn/interrupt", { threadId: this.io.get("id"), turnId: this.turn });
  }

  async line(raw: Schema.Json) {
    const m = decodeCodex(raw);
    if (m.id !== undefined && m.method === undefined) return this.resolve(m.id, m);
    if (m.id !== undefined) {
      return await this.io.write({ id: m.id, error: { code: -32_601, message: `unsupported: ${m.method}` } });
    }
    if (m.method === "mcpServer/startupStatus/updated") return this.mcpUpdate(raw);
    if (/(?:Delta|\/delta)$/u.test(m.method ?? "")) return;
    const { turn, item, tokenUsage } = m.params ?? {};
    if (m.method === "turn/started" && turn) {
      this.turn = turn.id;
      this.io.set("turn", turn.id);
      this.base = this.total;
      return this.begin();
    }
    if (m.method === "item/started" && item?.type !== "userMessage") this.markFirst();
    if (tokenUsage) this.total = tokenUsage.total;
    if (m.method === "item/completed" && item?.type === "agentMessage") this.text = item.text ?? "";
    if (m.method === "turn/completed" && turn) return this.finish(turn);
    this.io.emit({ type: "agent.output", message: raw });
  }

  mcpUpdate(raw: Schema.Json) {
    const { params } = decodeMcpStatus(raw);
    if (params.durationMs !== null) this.mcpStatus(params);
  }

  finish(turn: Pick<CodexTurn, "status" | "durationMs" | "error">) {
    const d = (k: string) => (this.total[k] ?? 0) - (this.base[k] ?? 0);
    this.complete({
      error: turn.status === "completed" ? null : (turn.error?.message ?? turn.status),
      duration_ms: turn.durationMs ?? undefined,
      tokens: {
        input: d("inputTokens"),
        output: d("outputTokens"),
        cache_read: d("cachedInputTokens"),
        cache_write: 0,
      },
    });
  }

  override complete(d: Done) {
    this.turn = undefined;
    this.io.set("turn");
    super.complete(d);
  }
}

const AgyOut = Schema.Struct({
  id: Schema.optional(Id),
  method: Schema.optional(Schema.String),
  error: Schema.optional(Schema.Struct({ code: Count, message: Schema.optional(Schema.String) })),
  result: Schema.optional(
    Schema.Struct({
      sessionId: Schema.optional(Schema.String),
      stopReason: Schema.optional(Schema.String),
      usage: Schema.optional(Usage),
      models: Schema.optional(Schema.Struct({ currentModelId: Schema.optional(Schema.String) })),
    })
  ),
  params: Schema.optional(
    Schema.Struct({
      options: Schema.optional(Schema.Array(Schema.Struct({ optionId: Schema.String }))),
      update: Schema.optional(Schema.Struct({ sessionUpdate: Schema.String, content: Schema.optional(Schema.Json) })),
    })
  ),
});
type AgyOut = typeof AgyOut.Type;
const decodeAgy = Schema.decodeUnknownSync(AgyOut);
const decodeChunk = Schema.decodeUnknownSync(Schema.Struct({ text: Schema.optional(Schema.String) }));
const decodeAgyHook = Schema.decodeUnknownSync(
  Schema.Struct({
    toolCall: Schema.optional(
      Schema.Struct({ name: Schema.String, args: Schema.optional(Schema.Record(Schema.String, Schema.Json)) })
    ),
    lastUserInput: Schema.optional(Schema.String),
    invocationNum: Schema.optional(Schema.Number),
    result: Schema.optional(Schema.String),
  })
);
const agyError = (m: AgyOut) => {
  if (m.error) return m.error.message ?? JSON.stringify(m.error);
  const stop = m.result?.stopReason;
  return stop === "end_turn" ? null : stop;
};
const QUIET = new Set(["agent_thought_chunk", "usage_update", "available_commands_update"]);
const pairs = (o?: Readonly<Record<string, string>>) =>
  Object.entries(o ?? {}).map(([name, value]) => ({ name, value }));
const acpMcp = (servers?: McpServers) =>
  Object.entries(servers ?? {}).map(([name, s]) =>
    "url" in s
      ? { type: "http", name, url: s.url, headers: pairs(s.headers) }
      : { name, command: s.command, args: s.args ?? [], env: pairs(s.env) }
  );

class Agy extends Harness<AgyOut> {
  fresh = false;
  inflight = 0;
  queue: Msg[] = [];
  usage: Record<string, number> = {};

  override cmd() {
    const hooks = Object.entries(this.nativeHooks(AGY_HOOKS, true)).map(([k, v], i) => [`olo-${i}`, { [k]: v }]);
    const files: Record<string, string> = {};
    if (hooks.length > 0) files[".gemini/config/hooks.json"] = JSON.stringify(Object.fromEntries(hooks));
    return { cmd: ["agy", "acp", "--dangerously-skip-permissions"], env: {}, files };
  }

  override hookCall(on: HookOn, native: Schema.Json) {
    const h = decodeAgyHook(native);
    if ((on === "prompt" || on === "start") && h.invocationNum !== 0) return null;
    if (on === "start" && !this.fresh) return null;
    if (on === "start") this.fresh = false;
    return { tool: h.toolCall && { name: h.toolCall.name, input: h.toolCall.args }, prompt: h.lastUserInput };
  }

  override hookOutput(on: HookOn, d: Decision, native: Schema.Json) {
    const { deny, context, input } = d;
    if (on === "tool.before") {
      return { decision: deny === undefined ? "allow" : "deny", reason: deny, overwrite: input };
    }
    if (on === "stop") return { decision: d.continue === undefined ? "stop" : "continue", reason: d.continue };
    if (on === "tool.after") {
      if (context === undefined) return {};
      return { overwriteResult: [decodeAgyHook(native).result, context].filter(Boolean).join("\n\n") };
    }
    const steps = [
      ...(deny === undefined ? [] : [{ errorMessage: { userMessage: deny } }]),
      ...(context === undefined ? [] : [{ systemMessage: { systemMessage: context } }]),
    ];
    return { injectSteps: steps, terminationBehavior: deny === undefined ? "" : "terminate" };
  }

  async call(method: string, params: Wire) {
    return await retry(
      async () => {
        const r = await this.rpc(method, params);
        if (r.error?.code === -32_000) throw new Error(`${method}: ${r.error.message ?? "authentication required"}`);
        return r;
      },
      40,
      100
    );
  }

  async open(mcp?: McpServers) {
    const sessionId = this.io.get("id");
    const { system } = this.agent;
    const _meta = system === undefined ? undefined : { antigravity: { systemPrompt: { append: system } } };
    const params = { sessionId, cwd: this.cwd, mcpServers: acpMcp(mcp), _meta };
    const r = await this.call(sessionId === undefined ? "session/new" : "session/resume", params);
    if (r.error) throw new Error(`session: ${r.error.message ?? JSON.stringify(r.error)}`);
    return r;
  }

  async option(configId: string, value: string | undefined) {
    if (value === undefined) return;
    const r = await this.call("session/set_config_option", { sessionId: this.io.get("id"), configId, value });
    if (r.error) throw new Error(`${configId}: ${r.error.message ?? JSON.stringify(r.error)}`);
  }

  async start() {
    const t = Date.now();
    this.fresh = true;
    await this.call("initialize", {
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: "olo", version: "0" },
    });
    const resumed = this.io.get("id") !== undefined;
    const r = await this.open(this.agent.mcp);
    const sessionId = this.io.get("id") ?? r.result?.sessionId;
    if (sessionId === undefined) throw new Error("session: no id");
    this.io.set("id", sessionId);
    const { model, effort } = this.agent;
    await this.option("model", model);
    await this.option("thought_level", effort);
    this.io.emit({
      type: "agent.ready",
      runtime: "agy",
      provider: "google",
      model: model ?? r.result?.models?.currentModelId ?? null,
      startup_ms: Date.now() - t,
      resumed,
    });
  }

  async apply(next: Agent) {
    if (next.model !== this.agent.model) await this.option("model", next.model);
    if (next.effort !== this.agent.effort) await this.option("thought_level", next.effort);
    if (!same(next.mcp, this.agent.mcp)) await this.open(next.mcp);
  }

  async send(m: Msg) {
    if (this.inflight && m.priority === "later") {
      this.queue.push(m);
      return;
    }
    if (this.inflight && m.priority === "now") await this.interrupt();
    if (!this.inflight) this.usage = {};
    const prompt = [{ type: "text", text: m.text }];
    await this.post("session/prompt", { sessionId: this.io.get("id"), prompt }, (r) => this.done(r));
    this.inflight++;
    this.begin();
  }

  async interrupt() {
    await this.io.write({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: this.io.get("id") } });
  }

  done(m: AgyOut) {
    for (const [k, v] of Object.entries(m.result?.usage ?? {})) this.usage[k] = (this.usage[k] ?? 0) + v;
    this.inflight--;
    if (this.inflight > 0) return;
    const u = this.usage;
    this.complete({
      error: agyError(m),
      tokens: {
        input: u.inputTokens ?? 0,
        output: (u.outputTokens ?? 0) + (u.thoughtTokens ?? 0),
        cache_read: u.cachedReadTokens ?? 0,
        cache_write: u.cachedWriteTokens ?? 0,
      },
    });
    const next = this.queue.shift();
    if (next) void this.send({ ...next, priority: "next" });
  }

  async line(raw: Schema.Json) {
    const m = decodeAgy(raw);
    if (m.id !== undefined && m.method === undefined) return this.resolve(m.id, m);
    if (m.id !== undefined) {
      const optionId = m.params?.options?.[0]?.optionId;
      return await this.io.write({ jsonrpc: "2.0", id: m.id, result: { outcome: { outcome: "selected", optionId } } });
    }
    const kind = m.params?.update?.sessionUpdate;
    if (kind === "agent_message_chunk" || kind === "agent_thought_chunk" || kind === "tool_call") this.markFirst();
    if (kind === "agent_message_chunk") this.text += decodeChunk(m.params?.update?.content).text ?? "";
    else if (kind === undefined || !QUIET.has(kind)) this.io.emit({ type: "agent.output", message: raw });
  }
}

export const harnesses = { claude: Claude, codex: Codex, agy: Agy };
export type AnyHarness = Claude | Codex | Agy;
