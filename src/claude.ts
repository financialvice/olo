import { Effect, Equal, Schema } from "effect";

import type { Agent, McpServers } from "./api.ts";
import { Count, Harness, harnessFailure, McpStatus, mapMcp } from "./harness.ts";
import type { Send } from "./harness.ts";
import type { Wire } from "./wire.ts";

const Out = Schema.Struct({
  type: Schema.String,
  subtype: Schema.optional(Schema.String),
  session_id: Schema.optional(Schema.String),
  uuid: Schema.optional(Schema.String),
  isReplay: Schema.optional(Schema.Boolean),
  request_id: Schema.optional(Schema.String),
  request: Schema.optional(Schema.Struct({ subtype: Schema.String })),
  response: Schema.optional(
    Schema.Struct({
      request_id: Schema.String,
      subtype: Schema.optional(Schema.String),
      error: Schema.optional(Schema.String),
      response: Schema.optional(
        Schema.Struct({
          mcpServers: Schema.optional(Schema.Array(McpStatus)),
          models: Schema.optional(
            Schema.Array(
              Schema.Struct({
                value: Schema.String,
                resolvedModel: Schema.optional(Schema.String),
                displayName: Schema.String,
                supportedEffortLevels: Schema.optional(Schema.Array(Schema.String)),
              })
            )
          ),
        })
      ),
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
type Out = typeof Out.Type;
const decode = Schema.decodeUnknownSync(Out);
const opt = (flag: string, v?: string) => (v === undefined ? [] : [flag, v]);
const ms = (seconds?: number) => (seconds === undefined ? undefined : seconds * 1000);
const mcp = (servers?: McpServers) =>
  mapMcp(servers, (s) =>
    "url" in s
      ? { type: "http", url: s.url, headers: s.headers, timeout: ms(s.timeout) }
      : { type: "stdio", command: s.command, args: s.args, env: s.env, timeout: ms(s.timeout) }
  );

export class Claude extends Harness<Out> {
  override cmd() {
    const { model, effort, system, nativeHooks: hooks } = this.agent;
    const settings = hooks && JSON.stringify({ hooks });
    return {
      cmd: [
        "claude",
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--replay-user-messages",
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

  control = Effect.fn("Claude.control")({ self: this }, function* control(request: Wire) {
    const id = `c${this.next++}`;
    const { response: r } = yield* this.ask(id, { type: "control_request", request_id: id, request });
    if (r?.subtype === "error") yield* harnessFailure(`Claude control request: ${r.error ?? "failed"}`);
    return r?.response;
  });

  onControl = Effect.fn("Claude.onControl")({ self: this }, function* onControl(m: Out) {
    const { response: r, request_id, request } = m;
    if (r) return this.resolve(r.request_id, m);
    if (request_id === undefined || request === undefined) return yield* Effect.void;
    const response =
      request.subtype === "elicitation"
        ? { subtype: "success", request_id, response: { action: "decline" } }
        : { subtype: "error", request_id, error: `unsupported: ${request.subtype}` };
    return yield* this.io.write({ type: "control_response", response });
  });

  servers = Effect.fn("Claude.servers")({ self: this }, function* configure(servers?: McpServers) {
    yield* this.control({ subtype: "mcp_set_servers", servers: mcp(servers) });
    const r = yield* this.control({ subtype: "mcp_status" });
    for (const s of r?.mcpServers ?? []) this.mcpStatus(s);
  });

  start = Effect.fn("Claude.start")({ self: this }, function* start(fresh: boolean) {
    const t = Date.now();
    if (!fresh) return;
    const init = yield* this.control({ subtype: "initialize" });
    const all = init?.models ?? [];
    const fallback = all.find((m) => m.value === "default")?.resolvedModel;
    const models = all.filter((m) => m.value !== "default");
    if (models.length > 0) {
      this.io.models(
        models.map((m) => ({
          id: m.value,
          name: m.displayName,
          efforts: m.supportedEffortLevels ?? [],
          default: m.resolvedModel === fallback,
        }))
      );
    }
    if (this.agent.mcp) yield* this.servers(this.agent.mcp);
    this.io.emit({
      type: "agent.ready",
      runtime: "claude-code",
      provider: "anthropic",
      model: this.agent.model ?? null,
      startup_ms: Date.now() - t,
      resumed: this.io.get("id") !== undefined,
    });
  });

  apply = Effect.fn("Claude.apply")({ self: this }, function* apply(next: Agent) {
    const { model, effort, mcp: servers } = this.agent;
    if (next.model !== model) yield* this.control({ subtype: "set_model", model: next.model });
    if (next.effort !== effort) {
      yield* this.control({ subtype: "apply_flag_settings", settings: { effortLevel: next.effort } });
    }
    if (!Equal.equals(next.mcp, servers)) yield* this.servers(next.mcp);
  });

  send = Effect.fn("Claude.send")({ self: this }, function* send(m: Send) {
    const message = { role: "user", content: m.text };
    yield* this.io.write({ type: "user", message, parent_tool_use_id: null, uuid: m.key });
  });

  interrupt = Effect.fn("Claude.interrupt")({ self: this }, function* interrupt() {
    yield* this.io.write({ type: "control_request", request_id: `c${this.next++}`, request: { subtype: "interrupt" } });
  });

  turnCost(total?: number) {
    if (total === undefined) return total;
    const previous = Number(this.io.get("cost") ?? 0);
    this.io.set("cost", String(total));
    return total < previous ? total : total - previous;
  }

  line = Effect.fn("Claude.line")({ self: this }, function* line(raw: Schema.Json) {
    const m = decode(raw);
    if (m.type.startsWith("control_")) return yield* this.onControl(m);
    if (m.isReplay === true) return this.io.ack(m.uuid);
    if (m.type === "system" && m.subtype === "init" && m.session_id !== undefined) {
      this.io.set("id", m.session_id);
      return this.begin();
    }
    if (m.type === "assistant") this.markFirst();
    if (m.type === "result") {
      const u = m.usage;
      this.io.emit({ type: "agent.output", message: raw });
      return this.complete({
        result: m.result,
        error: m.is_error === true ? (m.result ?? m.subtype) : null,
        duration_ms: m.duration_ms,
        cost_usd: this.turnCost(m.total_cost_usd),
        tokens: u && {
          input: (u.input_tokens ?? 0) + (u.cache_read_input_tokens ?? 0) + (u.cache_creation_input_tokens ?? 0),
          output: u.output_tokens ?? 0,
          cache_read: u.cache_read_input_tokens ?? 0,
          cache_write: u.cache_creation_input_tokens ?? 0,
        },
      });
    }
    if (m.type === "stream_event" || m.type === "rate_limit_event") return yield* Effect.void;
    return this.io.emit({ type: "agent.output", message: raw });
  });
}
