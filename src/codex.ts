import { Schema } from "effect";

import type { Agent, Cred, McpServers } from "./api.ts";
import { HOOK_EVENTS, Harness, Id, McpStatus, Usage, mapMcp, same } from "./harness.ts";
import type { Done, Launch, Send } from "./harness.ts";

const AUTH = ".codex/auth.json";
const DAY_MS = 24 * 3_600_000;
const Tokens = Schema.Struct({
  access_token: Schema.String,
  refresh_token: Schema.String,
  id_token: Schema.optional(Schema.String),
  account_id: Schema.optional(Schema.NullOr(Schema.String)),
});
const decodeObject = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Record(Schema.String, Schema.Json)));
const decodeAuth = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Struct({ tokens: Tokens })));
const decodeJwt = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Struct({ exp: Schema.Number })));
const decodeFresh = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      access_token: Schema.optionalKey(Schema.String),
      id_token: Schema.optionalKey(Schema.String),
      refresh_token: Schema.optionalKey(Schema.String),
    })
  )
);

export const refresh = async (cred: Cred) => {
  const text = cred.files?.[AUTH] ?? "";
  const raw = decodeObject(text);
  let { tokens } = decodeAuth(text);
  let stored = cred;
  const payload = tokens.access_token.split(".")[1] ?? "";
  const exp = decodeJwt(atob(payload.replaceAll("-", "+").replaceAll("_", "/"))).exp * 1000;
  if (exp - Date.now() < DAY_MS) {
    const r = await fetch("https://auth.openai.com/oauth/token", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        grant_type: "refresh_token",
        client_id: "app_EMoamEEZ73f0CkXaXp7hrann",
        refresh_token: tokens.refresh_token,
      }),
    });
    if (!r.ok) throw new Error(`codex refresh: ${r.status}`);
    tokens = { ...tokens, ...decodeFresh(await r.text()) };
    const auth = JSON.stringify({ ...raw, tokens, last_refresh: new Date().toISOString() });
    stored = { ...cred, files: { ...cred.files, [AUTH]: auth } };
  }
  const auth = JSON.stringify({ ...raw, tokens: { ...tokens, refresh_token: "" } });
  return { stored, cred: { ...cred, files: { ...cred.files, [AUTH]: auth } } };
};

const ClientId = Schema.optional(Schema.NullOr(Schema.String));
const Turn = Schema.Struct({
  id: Schema.String,
  status: Schema.String,
  durationMs: Schema.optional(Schema.NullOr(Schema.Number)),
  error: Schema.optional(Schema.NullOr(Schema.Struct({ message: Schema.String }))),
  items: Schema.optional(
    Schema.Array(
      Schema.Struct({ type: Schema.String, text: Schema.optional(Schema.NullOr(Schema.String)), clientId: ClientId })
    )
  ),
});
type Turn = typeof Turn.Type;
const Out = Schema.Struct({
  id: Schema.optional(Id),
  method: Schema.optional(Schema.String),
  error: Schema.optional(Schema.Json),
  result: Schema.optional(
    Schema.Struct({
      thread: Schema.optional(Schema.Struct({ id: Schema.String, turns: Schema.optional(Schema.Array(Turn)) })),
      model: Schema.optional(Schema.NullOr(Schema.String)),
      data: Schema.optional(
        Schema.Array(
          Schema.Struct({
            model: Schema.String,
            displayName: Schema.String,
            hidden: Schema.Boolean,
            isDefault: Schema.Boolean,
            defaultReasoningEffort: Schema.String,
            supportedReasoningEfforts: Schema.Array(Schema.Struct({ reasoningEffort: Schema.String })),
          })
        )
      ),
    })
  ),
  params: Schema.optional(
    Schema.Struct({
      turn: Schema.optional(Turn),
      item: Schema.optional(
        Schema.Struct({ type: Schema.String, text: Schema.optional(Schema.NullOr(Schema.String)), clientId: ClientId })
      ),
      tokenUsage: Schema.optional(Schema.Struct({ total: Usage })),
    })
  ),
});
type Out = typeof Out.Type;
const decode = Schema.decodeUnknownSync(Out);
const decodeMcpStatus = Schema.decodeUnknownSync(
  Schema.Struct({ params: Schema.Struct({ ...McpStatus.fields, durationMs: Schema.NullOr(Schema.Number) }) })
);
const mcp = (servers?: McpServers) =>
  mapMcp(servers, (s) =>
    "url" in s
      ? { url: s.url, http_headers: s.headers, tool_timeout_sec: s.timeout }
      : { command: s.command, args: s.args, env: s.env, tool_timeout_sec: s.timeout }
  );
const CONFIG = [
  'approval_policy="never"',
  'sandbox_mode="danger-full-access"',
  'cli_auth_credentials_store="file"',
  "check_for_update_on_startup=false",
  'history.persistence="none"',
  "analytics.enabled=false",
  "feedback.enabled=false",
];

export class Codex extends Harness<Out> {
  protected override readonly jsonrpc = undefined;
  override readonly socket: boolean = true;
  turn: string | undefined;
  base: Usage = {};
  total: Usage = {};

  override cmd({ home, port, hash }: Launch) {
    const listen = ["--listen", `ws://127.0.0.1:${port}`, "--ws-auth", "capability-token", "--ws-token-sha256", hash];
    return {
      cmd: ["codex", ...CONFIG.flatMap((v) => ["-c", v]), "app-server", ...listen],
      env: { CODEX_HOME: `${home}/.codex` },
    };
  }

  async servers(servers?: McpServers) {
    const edit = { keyPath: "mcp_servers", value: mcp(servers), mergeStrategy: "replace" };
    const w = await this.rpc("config/batchWrite", { edits: [edit], reloadUserConfig: true });
    const r = w.error === undefined ? await this.rpc("config/mcpServer/reload", undefined) : w;
    if (r.error !== undefined) throw new Error(`mcp: ${JSON.stringify(r.error)}`);
  }

  async start(fresh: boolean) {
    if (!fresh) return;
    const t = Date.now();
    await this.handshake();
    const threadId = this.io.get("id");
    const { model, system, hooks } = this.agent;
    const config = hooks === undefined ? undefined : { bypass_hook_trust: true, hooks: this.nativeHooks(HOOK_EVENTS) };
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
    const turns = r.result.thread.turns ?? [];
    for (const item of turns.flatMap((u) => u.items ?? [])) this.io.ack(item.clientId);
    this.reconcile(turns);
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

  override recover() {
    if (this.io.get("turn") !== undefined) this.adopt();
  }

  reconcile(turns: ReadonlyArray<Turn>) {
    const id = this.io.get("turn");
    if (id === undefined) return;
    const last = turns.find((u) => u.id === id);
    this.text = last?.items?.findLast((i) => i.type === "agentMessage")?.text ?? "";
    this.finish(last === undefined || last.status === "inProgress" ? { status: "harness restarted" } : last);
  }

  async handshake() {
    const init = await this.rpc("initialize", {
      clientInfo: { name: "olo", version: "0" },
      capabilities: { experimentalApi: true },
    });
    if (init.error !== undefined) throw new Error(`initialize: ${JSON.stringify(init.error)}`);
    await this.io.write({ method: "initialized" });
    const list = await this.rpc("model/list", {});
    const visible = (list.result?.data ?? []).filter((m) => !m.hidden);
    this.io.models(
      visible.map((m) => ({
        id: m.model,
        name: m.displayName,
        efforts: m.supportedReasoningEfforts.map((e) => e.reasoningEffort),
        default: m.isDefault,
        effort: m.defaultReasoningEffort,
      }))
    );
  }

  async apply(next: Agent) {
    if (!same(next.mcp, this.agent.mcp)) await this.servers(next.mcp);
  }

  async send(m: Send) {
    const threadId = this.io.get("id");
    const input = [{ type: "text", text: m.text }];
    if (this.turn !== undefined && m.priority === "now") await this.interrupt();
    const { model, effort } = this.agent;
    const queue = this.turn !== undefined && m.priority === "later";
    const params = queue ? { threadId, input } : { threadId, input, model, effort };
    await this.post(queue ? "thread/queue/add" : "turn/start", { ...params, clientUserMessageId: m.key }, (r) =>
      this.report(r)
    );
  }

  async interrupt() {
    if (this.turn === undefined) return;
    await this.post("turn/interrupt", { threadId: this.io.get("id"), turnId: this.turn }, (r) => this.report(r));
  }

  report(r: Out) {
    if (r.error !== undefined) this.io.emit({ type: "session.error", message: JSON.stringify(r.error) });
  }

  async line(raw: Schema.Json) {
    const m = decode(raw);
    if (m.id !== undefined && m.method === undefined) return this.resolve(m.id, m);
    if (m.id !== undefined) {
      return await this.io.write({ id: m.id, error: { code: -32_601, message: `unsupported: ${m.method}` } });
    }
    if (m.method === "mcpServer/startupStatus/updated") return this.mcpUpdate(raw);
    if (/(?:Delta|\/delta)$/u.test(m.method ?? "")) return;
    const { turn, item, tokenUsage } = m.params ?? {};
    if (m.method === "turn/started" && turn) {
      this.turn = turn.id;
      this.base = this.total;
      return this.begin(turn.id);
    }
    if (m.method === "item/started") this.onItem(item);
    if (tokenUsage) this.total = tokenUsage.total;
    if (m.method === "item/completed" && item?.type === "agentMessage") this.text = item.text ?? "";
    if (m.method === "turn/completed" && turn) return this.finish(turn);
    this.io.emit({ type: "agent.output", message: raw });
  }

  onItem(item?: { type: string; clientId?: string | null }) {
    this.io.ack(item?.clientId);
    if (item?.type !== "userMessage") this.markFirst();
  }

  mcpUpdate(raw: Schema.Json) {
    const { params } = decodeMcpStatus(raw);
    if (params.durationMs !== null) this.mcpStatus(params);
  }

  finish(turn: Pick<Turn, "status" | "durationMs" | "error">) {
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
    super.complete(d);
  }
}
