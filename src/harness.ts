import { Schema } from "effect";

export type Wire = string | number | boolean | null | undefined | readonly Wire[] | { readonly [key: string]: Wire };

export const Agent = Schema.Struct({
  harness: Schema.Literals(["claude", "codex", "agy"]),
  model: Schema.optional(Schema.String),
  effort: Schema.optional(Schema.String),
  system: Schema.optional(Schema.String),
});
export type Agent = typeof Agent.Type;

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

export type Event =
  | { type: "session.created"; id: string; workspace: string; agent: Agent }
  | ({ type: "message" } & Msg)
  | { type: "workspace.ready"; ms: number }
  | {
      type: "agent.ready";
      runtime: string;
      provider: string;
      model: string | null;
      startup_ms: number;
      resumed: boolean;
    }
  | { type: "agent.output"; message: Schema.Json }
  | { type: "agent.stdout"; line: string }
  | { type: "agent.exited" }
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
  getId: () => string | undefined;
  setId: (id: string) => void;
}

interface Done {
  result?: string;
  error?: string | null;
  duration_ms?: number;
  cost_usd?: number;
  tokens?: Tokens;
}

export const retry = async <T>(
  fn: (attempt: number) => Promise<T>,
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

abstract class Harness<M> {
  readonly agent: Agent;
  readonly io: Io;
  readonly pending = new Map<Id, (m: M) => void>();
  protected readonly jsonrpc: string | undefined = "2.0";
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

  abstract cmd(home: string): { cmd: string[]; env: Record<string, string> };
  abstract start(): Promise<void>;
  abstract send(m: Msg): Promise<void>;
  abstract interrupt(): Promise<void>;
  abstract line(raw: Schema.Json): Promise<void> | void;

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
    if (this.running && !this.first) this.first = Date.now();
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
      ttft_ms: this.first ? this.first - this.started : null,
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
  response: Schema.optional(Schema.Struct({ request_id: Schema.String })),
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
const decodeClaude = Schema.decodeUnknownSync(ClaudeOut);
const opt = (flag: string, v?: string) => (v === undefined ? [] : [flag, v]);

class Claude extends Harness<typeof ClaudeOut.Type> {
  cmd() {
    const { model, effort, system } = this.agent;
    const resume = this.io.getId();
    const base = ["claude", "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose"];
    return {
      cmd: [
        ...base,
        "--permission-mode",
        "bypassPermissions",
        ...opt("--model", model),
        ...opt("--effort", effort),
        ...opt("--append-system-prompt", system),
        ...opt("--resume", resume),
      ],
      env: { IS_SANDBOX: "1" },
    };
  }

  async start() {
    const t = Date.now();
    const { promise, resolve } = Promise.withResolvers<unknown>();
    this.pending.set("init", resolve);
    await this.io.write({ type: "control_request", request_id: "init", request: { subtype: "initialize" } });
    await promise;
    this.io.emit({
      type: "agent.ready",
      runtime: "claude-code",
      provider: "anthropic",
      model: this.agent.model ?? null,
      startup_ms: Date.now() - t,
      resumed: this.io.getId() !== undefined,
    });
  }

  async send(m: Msg) {
    this.begin();
    const message = { role: "user", content: m.text };
    await this.io.write({ type: "user", message, parent_tool_use_id: null, priority: m.priority });
  }

  async interrupt() {
    await this.io.write({
      type: "control_request",
      request_id: String(this.next++),
      request: { subtype: "interrupt" },
    });
  }

  line(raw: Schema.Json) {
    const m = decodeClaude(raw);
    if (m.type === "control_response" && m.response) return this.resolve(m.response.request_id, m);
    if (m.type === "system" && m.subtype === "init" && m.session_id !== undefined) {
      this.io.setId(m.session_id);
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

const CodexOut = Schema.Struct({
  id: Schema.optional(Id),
  method: Schema.optional(Schema.String),
  error: Schema.optional(Schema.Json),
  result: Schema.optional(
    Schema.Struct({
      thread: Schema.optional(Schema.Struct({ id: Schema.String })),
      model: Schema.optional(Schema.NullOr(Schema.String)),
    })
  ),
  params: Schema.optional(
    Schema.Struct({
      turn: Schema.optional(
        Schema.Struct({
          id: Schema.String,
          status: Schema.String,
          durationMs: Schema.optional(Schema.NullOr(Schema.Number)),
          error: Schema.optional(Schema.NullOr(Schema.Struct({ message: Schema.String }))),
        })
      ),
      item: Schema.optional(
        Schema.Struct({ type: Schema.String, text: Schema.optional(Schema.NullOr(Schema.String)) })
      ),
      tokenUsage: Schema.optional(Schema.Struct({ total: Usage })),
    })
  ),
});
const decodeCodex = Schema.decodeUnknownSync(CodexOut);

const CODEX_CONFIG = [
  'approval_policy="never"',
  'sandbox_mode="danger-full-access"',
  'cli_auth_credentials_store="file"',
  "check_for_update_on_startup=false",
  'history.persistence="none"',
  "analytics.enabled=false",
  "feedback.enabled=false",
];

class Codex extends Harness<typeof CodexOut.Type> {
  protected override readonly jsonrpc = undefined;
  turn: string | undefined;
  base: Usage = {};
  total: Usage = {};

  override cmd(home: string) {
    return {
      cmd: ["codex", ...CODEX_CONFIG.flatMap((v) => ["-c", v]), "app-server"],
      env: { CODEX_HOME: `${home}/.codex` },
    };
  }

  async start() {
    const t = Date.now();
    const init = await this.rpc("initialize", {
      clientInfo: { name: "olo", version: "0" },
      capabilities: { experimentalApi: true },
    });
    if (init.error !== undefined) throw new Error(`initialize: ${JSON.stringify(init.error)}`);
    await this.io.write({ method: "initialized" });
    const threadId = this.io.getId();
    const { model, system } = this.agent;
    const r =
      threadId === undefined
        ? await this.rpc("thread/start", {
            model,
            cwd: "/workspace",
            approvalPolicy: "never",
            sandbox: "danger-full-access",
            developerInstructions: system,
          })
        : await this.rpc("thread/resume", { threadId });
    if (!r.result?.thread) throw new Error(`thread: ${JSON.stringify(r.error ?? null)}`);
    this.io.setId(r.result.thread.id);
    this.io.emit({
      type: "agent.ready",
      runtime: "codex",
      provider: "openai",
      model: r.result.model ?? model ?? null,
      startup_ms: Date.now() - t,
      resumed: threadId !== undefined,
    });
  }

  async send(m: Msg) {
    const threadId = this.io.getId();
    const input = [{ type: "text", text: m.text }];
    if (this.turn !== undefined && m.priority === "now") await this.interrupt();
    const r =
      this.turn !== undefined && m.priority === "later"
        ? await this.rpc("thread/queue/add", { threadId, clientUserMessageId: m.id ?? crypto.randomUUID(), input })
        : await this.rpc("turn/start", { threadId, input, effort: this.agent.effort });
    if (r.error !== undefined) this.io.emit({ type: "session.error", message: JSON.stringify(r.error) });
  }

  async interrupt() {
    if (this.turn !== undefined) await this.rpc("turn/interrupt", { threadId: this.io.getId(), turnId: this.turn });
  }

  line(raw: Schema.Json) {
    const m = decodeCodex(raw);
    if (m.id !== undefined && m.method === undefined) return this.resolve(m.id, m);
    if (/(?:Delta|\/delta)$/u.test(m.method ?? "")) return;
    const { turn, item, tokenUsage } = m.params ?? {};
    if (m.method === "turn/started" && turn) {
      this.turn = turn.id;
      this.base = this.total;
      return this.begin();
    }
    if (m.method === "item/started" && item?.type !== "userMessage") this.markFirst();
    if (tokenUsage) this.total = tokenUsage.total;
    if (m.method === "item/completed" && item?.type === "agentMessage") this.text = item.text ?? "";
    if (m.method === "turn/completed" && turn) return this.finish(turn);
    this.io.emit({ type: "agent.output", message: raw });
  }

  finish(turn: { status: string; durationMs?: number | null; error?: { message: string } | null }) {
    const d = (k: string) => (this.total[k] ?? 0) - (this.base[k] ?? 0);
    this.turn = undefined;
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
const agyError = (m: AgyOut) => {
  if (m.error) return m.error.message ?? JSON.stringify(m.error);
  const stop = m.result?.stopReason;
  return stop === "end_turn" ? null : stop;
};
const QUIET = new Set(["agent_thought_chunk", "usage_update", "available_commands_update"]);

class Agy extends Harness<AgyOut> {
  inflight = 0;
  queue: Msg[] = [];
  usage: Record<string, number> = {};

  override cmd() {
    return { cmd: ["agy", "acp", "--dangerously-skip-permissions"], env: {} };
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

  async start() {
    const t = Date.now();
    await this.call("initialize", {
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: "olo", version: "0" },
    });
    const { model, system } = this.agent;
    const id = this.io.getId();
    const meta = system === undefined ? undefined : { antigravity: { systemPrompt: { append: system } } };
    const r =
      id === undefined
        ? await this.call("session/new", { cwd: "/workspace", mcpServers: [], _meta: meta })
        : await this.call("session/resume", { sessionId: id, cwd: "/workspace", mcpServers: [] });
    const sessionId = id ?? r.result?.sessionId;
    if (sessionId === undefined) throw new Error(`session: ${JSON.stringify(r.error ?? null)}`);
    this.io.setId(sessionId);
    if (model !== undefined) await this.call("session/set_model", { sessionId, modelId: model });
    this.io.emit({
      type: "agent.ready",
      runtime: "agy",
      provider: "google",
      model: model ?? r.result?.models?.currentModelId ?? null,
      startup_ms: Date.now() - t,
      resumed: id !== undefined,
    });
  }

  async send(m: Msg) {
    if (this.inflight && m.priority === "later") {
      this.queue.push(m);
      return;
    }
    if (this.inflight && m.priority === "now") await this.interrupt();
    if (!this.inflight) this.usage = {};
    this.begin();
    this.inflight++;
    const prompt = [{ type: "text", text: m.text }];
    await this.post("session/prompt", { sessionId: this.io.getId(), prompt }, (r) => this.done(r));
  }

  async interrupt() {
    await this.io.write({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: this.io.getId() } });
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
