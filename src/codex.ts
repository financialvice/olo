import { Effect, Equal, Option, Schema } from "effect";

import { scoped } from "../agent/dist/codex/methods.ts";
import type { Agent, McpServers } from "./api.ts";
import { Harness, harnessFailure, Id, McpStatus, Usage, mapMcp } from "./harness.ts";
import type { HarnessError, Io, Send } from "./harness.ts";
import { refresh, reserved } from "./protocol.ts";

const incoming = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Union([
      Schema.Struct({
        id: Id,
        method: Schema.String,
        params: Schema.optional(Schema.NullOr(Schema.Record(Schema.String, Schema.Json))),
      }),
      Schema.Struct({ id: Id, result: Schema.Json }),
      Schema.Struct({ id: Id, error: Schema.Struct({ code: Schema.Int, message: Schema.String }) }),
    ])
  )
);
const envelope = Schema.decodeUnknownSync(
  Schema.Struct({
    id: Schema.optional(Id),
    method: Schema.optional(Schema.String),
    result: Schema.optional(Schema.Json),
    error: Schema.optional(Schema.Json),
  })
);
const searchPartial = Schema.decodeUnknownSync(
  Schema.Struct({ params: Schema.Struct({ requestId: Id, data: Schema.Json }) })
);
const ClientId = Schema.optional(Schema.NullOr(Schema.String));
const Item = Schema.Struct({
  type: Schema.String,
  id: Schema.optional(Schema.String),
  text: Schema.optional(Schema.NullOr(Schema.String)),
  content: Schema.optional(Schema.Unknown),
  clientId: ClientId,
});
const parts = Schema.decodeUnknownOption(Schema.Array(Schema.Struct({ text: Schema.optional(Schema.String) })));
const Turn = Schema.Struct({
  id: Schema.String,
  status: Schema.String,
  durationMs: Schema.optional(Schema.NullOr(Schema.Number)),
  error: Schema.optional(Schema.NullOr(Schema.Struct({ message: Schema.String }))),
  items: Schema.optional(Schema.Array(Item)),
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
      previousAccountId: ClientId,
      turn: Schema.optional(Turn),
      item: Schema.optional(Item),
      tokenUsage: Schema.optional(Schema.Struct({ total: Usage })),
    })
  ),
});
type Out = typeof Out.Type;
const decode = Schema.decodeUnknownSync(Out);
const usage = Schema.decodeUnknownSync(Schema.fromJsonString(Usage));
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
  // WARNING: Codex echoes clientUserMessageId but does not deduplicate it.
  override readonly dedupes = false;
  readonly login: (
    previousAccount?: string | null
  ) => Effect.Effect<{ accessToken: string; chatgptAccountId: string; chatgptPlanType: null }, HarnessError>;

  constructor(agent: Agent, io: Io, cwd: string | undefined, login: Codex["login"]) {
    super(agent, io, cwd);
    this.login = login;
  }

  base: Usage = {};
  total: Usage = {};

  peer?: WebSocket;
  calls = new Map<Id, Id>();
  answering = new Set<Id>();
  voice = false;

  attach() {
    if (this.peer) return Response.json({ error: "Codex already connected" }, { status: 409 });
    const { 0: client, 1: ws } = new WebSocketPair();
    this.peer = ws;
    ws.accept();
    ws.addEventListener("message", ({ data }) => {
      if (this.peer !== ws) return;
      const decoded = incoming(data);
      if (Option.isNone(decoded)) {
        ws.send(JSON.stringify({ id: null, error: { code: -32_600, message: "Invalid Codex request" } }));
        return;
      }
      const msg = decoded.value;
      if ("method" in msg) {
        if (reserved.some((method) => method === msg.method)) {
          ws.send(JSON.stringify({ id: msg.id, error: { code: -32_601, message: "Olo manages this Codex method" } }));
          return;
        }
        if (this.calls.size >= 256) {
          ws.send(JSON.stringify({ id: msg.id, error: { code: -32_001, message: "Too many pending requests" } }));
          return;
        }
        let { params } = msg;
        if (msg.method.endsWith("/cancel") && params?.requestId !== undefined) {
          const pending = [...this.calls].find(([, external]) => external === msg.params?.requestId);
          params = { ...params, requestId: pending?.[0] ?? "unknown" };
        }
        const id = this.next++;
        this.calls.set(id, msg.id);
        if (scoped.has(msg.method)) params = { ...params, threadId: this.io.get("id") ?? null };
        if (msg.method === "thread/realtime/start") {
          this.voice = true;
          params = { version: "v3", ...params };
        }
        Effect.runSync(this.io.write({ id, method: msg.method, params }));
      } else if (this.answering.delete(msg.id)) Effect.runSync(this.io.write(msg));
    });
    const closed = () => {
      if (this.peer !== ws) return;
      this.peer = undefined;
      this.calls.clear();
      if (this.voice) {
        this.voice = false;
        Effect.runSync(
          this.io.write({ id: this.next++, method: "thread/realtime/stop", params: { threadId: this.io.get("id") } })
        );
      }
      for (const id of this.answering) {
        Effect.runSync(this.io.write({ id, error: { code: -32_603, message: "Client disconnected" } }));
      }
      this.answering.clear();
    };
    ws.addEventListener("close", closed);
    ws.addEventListener("error", closed);
    return new Response(null, { status: 101, webSocket: client });
  }

  override disconnect() {
    super.disconnect();
    if (this.peer?.readyState === WebSocket.OPEN) this.peer.close(1011, "Codex disconnected");
    this.peer = undefined;
    this.calls.clear();
    this.answering.clear();
  }

  override cmd(home: string) {
    return {
      cmd: ["codex", ...CONFIG.flatMap((v) => ["-c", v]), "app-server"],
      env: { CODEX_HOME: `${home}/.codex` },
    };
  }

  servers = Effect.fn("Codex.servers")({ self: this }, function* configure(servers?: McpServers) {
    const edit = { keyPath: "mcp_servers", value: mcp(servers), mergeStrategy: "replace" };
    const w = yield* this.rpc("config/batchWrite", { edits: [edit], reloadUserConfig: true });
    const r = w.error === undefined ? yield* this.rpc("config/mcpServer/reload", undefined) : w;
    if (r.error !== undefined) yield* harnessFailure(`mcp: ${JSON.stringify(r.error)}`);
  });

  tools() {
    return this.agent.dynamicTools?.map((tool) => ({ type: "function", ...tool }));
  }

  start = Effect.fn("Codex.start")({ self: this }, function* start(fresh: boolean) {
    if (!fresh) return;
    const t = Date.now();
    yield* this.handshake();
    const threadId = this.io.get("id");
    const { model, system, nativeHooks: hooks } = this.agent;
    const config = hooks && { bypass_hook_trust: true, hooks };
    const r =
      threadId === undefined
        ? yield* this.rpc("thread/start", {
            model,
            cwd: this.cwd,
            approvalPolicy: "never",
            sandbox: "danger-full-access",
            developerInstructions: system,
            dynamicTools: this.tools(),
            config,
          })
        : yield* this.rpc("thread/resume", { threadId, config });
    const thread =
      r.result?.thread ??
      (yield* harnessFailure(
        `thread/${threadId === undefined ? "start" : "resume"}: ${JSON.stringify(r.error ?? null)}`
      ));
    this.io.set("id", thread.id);
    const turns = thread.turns ?? [];

    this.reconcile(turns);
    if (this.agent.mcp !== undefined && !this.running) yield* this.servers(this.agent.mcp);
    this.io.emit({
      type: "agent.ready",
      runtime: "codex",
      provider: "openai",
      model: r.result?.model ?? model ?? null,
      startup_ms: Date.now() - t,
      resumed: threadId !== undefined,
    });
  });

  override recover() {
    this.total = usage(this.io.get("usage") ?? "{}");
    this.base = this.total;
  }

  reconcile(turns: ReadonlyArray<Turn>) {
    for (const item of turns.flatMap((u) => u.items ?? [])) this.io.ack(item.clientId);
    const id = this.io.get("turn");
    if (id === undefined) return;
    const last = turns.find((u) => u.id === id);
    this.text = last?.items?.findLast((i) => i.type === "agentMessage")?.text ?? "";
    this.finish(last === undefined || last.status === "inProgress" ? { status: "harness restarted" } : last);
  }

  handshake = Effect.fn("Codex.handshake")({ self: this }, function* handshake() {
    const init = yield* this.rpc("initialize", {
      clientInfo: { name: "olo", version: "0" },
      capabilities: { experimentalApi: true },
    });
    if (init.error !== undefined) yield* harnessFailure(`initialize: ${JSON.stringify(init.error)}`);
    yield* this.io.write({ method: "initialized" });
    const grant = yield* this.login();
    const reply = yield* this.rpc("account/login/start", { type: "chatgptAuthTokens", ...grant });
    if (reply.error !== undefined) yield* harnessFailure("Codex rejected the account login.");
    const list = yield* this.rpc("model/list", {});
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
  });

  apply = Effect.fn("Codex.apply")({ self: this }, function* apply(next: Agent) {
    if (!Equal.equals(next.mcp, this.agent.mcp)) yield* this.servers(next.mcp);
  });

  send = Effect.fn("Codex.send")({ self: this }, function* send(m: Send) {
    const threadId = this.io.get("id");
    const input = [{ type: "text", text: m.text }];
    const { model, effort } = this.agent;
    yield* this.post("turn/start", { threadId, input, model, effort, clientUserMessageId: m.key }, (r) => {
      if (r.error !== undefined) this.io.ack(m.key, JSON.stringify(r.error));
    });
  });

  interrupt = Effect.fn("Codex.interrupt")({ self: this }, function* interrupt() {
    const turnId = this.io.get("turn");
    if (turnId === undefined) return;
    yield* this.post("turn/interrupt", { threadId: this.io.get("id"), turnId }, (r) => this.report(r));
  });

  report(r: Out) {
    if (r.error !== undefined) this.io.emit({ type: "thread.error", message: JSON.stringify(r.error) });
  }

  request = Effect.fn("Codex.request")(
    { self: this },
    function* request(id: Id, method?: string, previousAccount?: string | null) {
      if (method === refresh) {
        const reply = yield* this.login(previousAccount ?? null).pipe(
          Effect.match({
            onSuccess: (result) => ({ id, result }),
            onFailure: ({ message }) => ({ id, error: { code: -32_603, message } }),
          })
        );
        return yield* this.io.write(reply);
      }
      return yield* this.io.write({ id, error: { code: -32_601, message: `unsupported: ${method}` } });
    }
  );

  forward(raw: Schema.Json) {
    const { id, method, result, error } = envelope(raw);
    if (id !== undefined && method === undefined) {
      const external = this.calls.get(id);
      if (external === undefined) this.resolve(id, decode(raw));
      else {
        this.calls.delete(id);
        this.peer?.send(JSON.stringify({ id: external, result, error }));
      }
      return true;
    }
    if (method === undefined) return false;
    if (method === "thread/realtime/closed") this.voice = false;
    if (this.peer?.readyState === WebSocket.OPEN && method !== refresh) {
      if (method === "thread/search/partial") {
        const { params } = searchPartial(raw);
        const requestId = this.calls.get(params.requestId);
        if (requestId !== undefined) this.peer.send(JSON.stringify({ method, params: { ...params, requestId } }));
        return true;
      }
      this.peer.send(JSON.stringify(raw));
      if (id !== undefined) {
        this.answering.add(id);
        return true;
      }
    }
    return method.startsWith("thread/realtime/") || /(?:Delta|\/delta)$/u.test(method);
  }

  line = Effect.fn("Codex.line")({ self: this }, function* line(raw: Schema.Json) {
    if (this.forward(raw)) return yield* Effect.void;
    const m = decode(raw);
    if (m.id !== undefined) return yield* this.request(m.id, m.method, m.params?.previousAccountId);
    if (m.method === "mcpServer/startupStatus/updated") return this.mcpUpdate(raw);
    const { turn, item, tokenUsage } = m.params ?? {};
    if (m.method === "turn/started" && turn) {
      this.base = this.total;
      return this.begin(turn.id);
    }
    if (m.method === "item/started") this.onItem(item);
    if (tokenUsage) this.total = tokenUsage.total;
    if (m.method === "item/completed" && item?.type === "agentMessage") this.text = item.text ?? "";
    if (m.method === "turn/completed" && turn) return this.finish(turn);
    return this.io.emit({ type: "agent.output", message: raw });
  });

  onItem(item?: typeof Item.Type) {
    if (item?.type !== "userMessage") return this.markFirst();
    const content = parts(item.content);
    const text = Option.isSome(content) ? content.value.map((c) => c.text ?? "").join("") : "";
    const id =
      typeof item.clientId === "string" && item.clientId.length > 0 && item.clientId.length <= 256
        ? item.clientId
        : item.id;
    this.io.ack(item.clientId, undefined, id !== undefined && text ? { id, text } : undefined);
  }

  mcpUpdate(raw: Schema.Json) {
    const { params } = decodeMcpStatus(raw);
    if (params.durationMs !== null) this.mcpStatus(params);
  }

  finish(turn: Pick<Turn, "status" | "durationMs" | "error">) {
    this.io.set("usage", JSON.stringify(this.total));
    const d = (k: string) => (this.total[k] ?? 0) - (this.base[k] ?? 0);
    this.complete({
      error: turn.status === "completed" ? null : (turn.error?.message ?? turn.status),
      duration_ms: turn.durationMs ?? undefined,
      tokens: {
        input: d("inputTokens"),
        output: d("outputTokens"),
        cache_read: d("cachedInputTokens"),
        cache_write: d("cacheWriteInputTokens"),
      },
    });
  }
}
