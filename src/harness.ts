export interface Msg {
  text: string;
  priority?: "now" | "next" | "later";
  id?: string;
}
export interface Agent {
  harness: "claude" | "codex" | "agy";
  model?: string;
  effort?: string;
  system?: string;
}
export interface Io {
  write(m: unknown): Promise<void>;
  emit(type: string, data?: unknown): void;
  get<T = any>(k: string): T | undefined;
  set(k: string, v: unknown): void;
}
interface Tokens {
  input: number;
  output: number;
  cache_read: number;
  cache_write: number;
}

export abstract class Harness {
  pending = new Map<number, (m: any) => void>();
  next = 1;

  constructor(
    public agent: Agent,
    public io: Io
  ) {}

  abstract cmd(home: string): { cmd: string[]; env?: Record<string, string> };
  abstract start(): Promise<void>;
  abstract send(m: Msg): Promise<void>;
  abstract interrupt(): Promise<void>;
  abstract line(m: any): void;

  rpc(method: string, params: unknown, kind?: string, jsonrpc = true): Promise<any> {
    const id = this.next++;
    if (kind) this.io.set(`rpc:${id}`, kind);
    return new Promise((resolve) => {
      this.pending.set(id, resolve);
      this.io.write({ ...(jsonrpc ? { jsonrpc: "2.0" } : {}), id, method, params });
    });
  }

  response(m: any) {
    const kind = this.io.get<string>(`rpc:${m.id}`);
    if (kind) this.io.set(`rpc:${m.id}`, undefined);
    const waiter = this.pending.get(m.id);
    this.pending.delete(m.id);
    waiter?.(m);
    return kind;
  }

  begin() {
    if (this.io.get("running")) return;
    for (const [k, v] of Object.entries({ running: true, start: Date.now(), first: undefined, text: "" })) {
      this.io.set(k, v);
    }
    this.io.emit("turn.started");
  }

  first() {
    if (this.io.get("running") && !this.io.get("first")) this.io.set("first", Date.now());
  }

  async stop() {
    if (this.io.get("running")) this.io.set("stopped", true);
    await this.interrupt();
  }

  complete(o: {
    result?: string | null;
    error?: string | null;
    duration_ms?: number;
    cost_usd?: number | null;
    tokens?: Tokens;
  }) {
    if (!this.io.get("running")) return;
    if (this.io.get("stopped")) o = { ...o, error: "interrupted" };
    const start = this.io.get<number>("start")!;
    const first = this.io.get<number>("first");
    this.io.emit("turn.completed", {
      result: o.error ? null : (o.result ?? this.io.get("text") ?? ""),
      error: o.error ?? null,
      duration_ms: o.duration_ms ?? Date.now() - start,
      ttft_ms: first ? first - start : null,
      cost_usd: o.cost_usd ?? null,
      tokens: o.tokens ?? null,
    });
    this.io.set("running", false);
    this.io.set("stopped", undefined);
    this.io.emit("session.idle");
  }
}

class Claude extends Harness {
  cmd() {
    const a = this.agent;
    const resume = this.io.get<string>("hid");
    const opt = (flag: string, v?: string) => (v ? [flag, v] : []);
    return {
      cmd: [
        "claude",
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--permission-mode",
        "bypassPermissions",
        ...opt("--model", a.model),
        ...opt("--effort", a.effort),
        ...opt("--append-system-prompt", a.system),
        ...opt("--resume", resume),
      ],
      env: { IS_SANDBOX: "1" },
    };
  }

  async start() {
    const t = Date.now();
    await new Promise<void>((resolve) => {
      this.pending.set(0, () => resolve());
      this.io.write({ type: "control_request", request_id: "0", request: { subtype: "initialize" } });
    });
    this.io.emit("agent.ready", {
      runtime: "claude-code",
      provider: "anthropic",
      model: this.agent.model ?? null,
      startup_ms: Date.now() - t,
      resumed: !!this.io.get("hid"),
    });
  }

  async send(m: Msg) {
    this.begin();
    await this.io.write({
      type: "user",
      message: { role: "user", content: m.text },
      parent_tool_use_id: null,
      ...(m.priority ? { priority: m.priority } : {}),
    });
  }

  async interrupt() {
    await this.io.write({
      type: "control_request",
      request_id: String(this.next++),
      request: { subtype: "interrupt" },
    });
  }

  line(m: any) {
    if (m.type === "control_response") return this.pending.get(Number(m.response?.request_id))?.(m);
    if (m.type === "system" && m.subtype === "init") return (this.io.set("hid", m.session_id), this.begin());
    if (m.type === "assistant") this.first();
    if (m.type === "result") {
      const u = m.usage ?? {};
      return this.complete({
        result: m.result,
        error: m.is_error ? (m.result ?? m.subtype) : null,
        duration_ms: m.duration_ms,
        cost_usd: m.total_cost_usd,
        tokens: {
          input: u.input_tokens ?? 0,
          output: u.output_tokens ?? 0,
          cache_read: u.cache_read_input_tokens ?? 0,
          cache_write: u.cache_creation_input_tokens ?? 0,
        },
      });
    }
    if (m.type === "stream_event" || m.type === "rate_limit_event") return;
    this.io.emit("agent.output", m);
  }
}

class Codex extends Harness {
  cmd(home: string) {
    const c = [
      'approval_policy="never"',
      'sandbox_mode="danger-full-access"',
      'cli_auth_credentials_store="file"',
      "check_for_update_on_startup=false",
      'history.persistence="none"',
      "analytics.enabled=false",
      "feedback.enabled=false",
    ];
    return { cmd: ["codex", ...c.flatMap((v) => ["-c", v]), "app-server"], env: { CODEX_HOME: `${home}/.codex` } };
  }

  call(method: string, params: unknown) {
    return this.rpc(method, params, undefined, false);
  }

  async start() {
    const t = Date.now();
    const r = await this.call("initialize", {
      clientInfo: { name: "olo", version: "0" },
      capabilities: { experimentalApi: true },
    });
    if (r.error) throw new Error(`initialize: ${JSON.stringify(r.error)}`);
    await this.io.write({ method: "initialized" });
    const threadId = this.io.get<string>("hid");
    const a = this.agent;
    const t2 = threadId
      ? await this.call("thread/resume", { threadId })
      : await this.call("thread/start", {
          model: a.model,
          cwd: "/workspace",
          approvalPolicy: "never",
          sandbox: "danger-full-access",
          developerInstructions: a.system,
        });
    if (t2.error) throw new Error(`thread: ${JSON.stringify(t2.error)}`);
    this.io.set("hid", t2.result.thread.id);
    this.io.emit("agent.ready", {
      runtime: "codex",
      provider: "openai",
      model: t2.result.model ?? a.model ?? null,
      startup_ms: Date.now() - t,
      resumed: !!threadId,
    });
  }

  async send(m: Msg) {
    const threadId = this.io.get<string>("hid");
    const turnId = this.io.get<string>("turn");
    const input = [{ type: "text", text: m.text }];
    if (turnId && m.priority === "now") await this.call("turn/interrupt", { threadId, turnId });
    const r =
      turnId && m.priority === "later"
        ? await this.call("thread/queue/add", { threadId, clientUserMessageId: m.id ?? crypto.randomUUID(), input })
        : await this.call("turn/start", { threadId, input, effort: this.agent.effort });
    if (r.error) this.io.emit("session.error", { message: JSON.stringify(r.error) });
  }

  async interrupt() {
    const turnId = this.io.get<string>("turn");
    if (turnId) await this.call("turn/interrupt", { threadId: this.io.get("hid"), turnId });
  }

  line(m: any) {
    if (m.id !== undefined && !m.method) return void this.response(m);
    const p = m.params ?? {};
    if (m.method?.endsWith("Delta") || m.method?.endsWith("/delta")) return;
    if (m.method === "turn/started") {
      this.io.set("turn", p.turn.id);
      this.io.set("base", this.io.get("total") ?? {});
      return this.begin();
    }
    if (m.method === "item/started" && p.item?.type !== "userMessage") this.first();
    if (m.method === "thread/tokenUsage/updated") this.io.set("total", p.tokenUsage.total);
    if (m.method === "item/completed" && p.item?.type === "agentMessage") this.io.set("text", p.item.text);
    if (m.method === "turn/completed") {
      const total = this.io.get("total") ?? {};
      const base = this.io.get("base") ?? {};
      const d = (k: string) => (total[k] ?? 0) - (base[k] ?? 0);
      this.io.set("turn", undefined);
      return this.complete({
        error: p.turn.status === "completed" ? null : (p.turn.error?.message ?? p.turn.status),
        duration_ms: p.turn.durationMs,
        tokens: {
          input: d("inputTokens"),
          output: d("outputTokens"),
          cache_read: d("cachedInputTokens"),
          cache_write: 0,
        },
      });
    }
    this.io.emit("agent.output", m);
  }
}

class Agy extends Harness {
  cmd() {
    return { cmd: ["agy", "acp", "--dangerously-skip-permissions"], env: {} };
  }

  async call(method: string, params: unknown, kind?: string): Promise<any> {
    for (let i = 0; ; i++) {
      const r = await this.rpc(method, params, kind);
      if (r.error?.code !== -32_000 || i > 40) return r;
      await scheduler.wait(100);
    }
  }

  async start() {
    const t = Date.now();
    await this.call("initialize", {
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: "olo", version: "0" },
    });
    const a = this.agent;
    let sessionId = this.io.get<string>("hid");
    const resumed = !!sessionId;
    const r = sessionId
      ? await this.call("session/resume", { sessionId, cwd: "/workspace", mcpServers: [] })
      : await this.call("session/new", {
          cwd: "/workspace",
          mcpServers: [],
          ...(a.system ? { _meta: { antigravity: { systemPrompt: { append: a.system } } } } : {}),
        });
    if (r.error) throw new Error(`session: ${JSON.stringify(r.error)}`);
    sessionId ??= r.result.sessionId as string;
    this.io.set("hid", sessionId);
    if (a.model) await this.call("session/set_model", { sessionId, modelId: a.model });
    this.io.emit("agent.ready", {
      runtime: "agy",
      provider: "google",
      model: a.model ?? r.result.models?.currentModelId ?? null,
      startup_ms: Date.now() - t,
      resumed,
    });
  }

  async send(m: Msg) {
    const sessionId = this.io.get("hid");
    const inflight = this.io.get<number>("inflight") ?? 0;
    if (inflight && m.priority === "later") return this.io.set("queue", [...(this.io.get<Msg[]>("queue") ?? []), m]);
    if (inflight && m.priority === "now") await this.interrupt();
    if (!inflight) this.io.set("usage", {});
    this.begin();
    this.io.set("inflight", (this.io.get<number>("inflight") ?? 0) + 1);
    this.rpc("session/prompt", { sessionId, prompt: [{ type: "text", text: m.text }] }, "prompt");
  }

  async interrupt() {
    await this.io.write({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: this.io.get("hid") } });
  }

  done(m: any) {
    const u = m.result?.usage ?? {};
    const sum = this.io.get("usage") ?? {};
    for (const k of Object.keys(u)) sum[k] = (sum[k] ?? 0) + u[k];
    this.io.set("usage", sum);
    const inflight = (this.io.get<number>("inflight") ?? 1) - 1;
    this.io.set("inflight", inflight);
    if (inflight > 0) return;
    const stop = m.result?.stopReason;
    this.complete({
      error: m.error ? (m.error.message ?? JSON.stringify(m.error)) : stop === "end_turn" ? null : stop,
      tokens: {
        input: sum.inputTokens ?? 0,
        output: (sum.outputTokens ?? 0) + (sum.thoughtTokens ?? 0),
        cache_read: sum.cachedReadTokens ?? 0,
        cache_write: sum.cachedWriteTokens ?? 0,
      },
    });
    const [next, ...queue] = this.io.get<Msg[]>("queue") ?? [];
    this.io.set("queue", queue);
    if (next) this.send({ ...next, priority: "next" });
  }

  line(m: any) {
    if (m.id !== undefined && !m.method) return this.response(m) === "prompt" ? this.done(m) : undefined;
    if (m.id !== undefined) {
      return void this.io.write({
        jsonrpc: "2.0",
        id: m.id,
        result: { outcome: { outcome: "selected", optionId: m.params?.options?.[0]?.optionId } },
      });
    }
    const u = m.params?.update;
    const kind = u?.sessionUpdate;
    if (kind === "agent_message_chunk" || kind === "agent_thought_chunk" || kind === "tool_call") this.first();
    if (kind === "agent_message_chunk") {
      return this.io.set("text", (this.io.get("text") ?? "") + (u.content?.text ?? ""));
    }
    if (kind === "agent_thought_chunk" || kind === "usage_update" || kind === "available_commands_update") return;
    this.io.emit("agent.output", m);
  }
}

export const harnesses = { claude: Claude, codex: Codex, agy: Agy };
