import { Effect, Schedule, Schema } from "effect";

import type { Agent, McpServers } from "./api.ts";
import { Count, Harness, harnessFailure, Id, Usage } from "./harness.ts";
import type { Done, Send } from "./harness.ts";
import type { Wire } from "./wire.ts";

const QUIET = new Set(["agent_thought_chunk", "usage_update", "available_commands_update"]);
const Option = Schema.Struct({
  id: Schema.String,
  currentValue: Schema.optional(Schema.String),
  options: Schema.optional(Schema.Array(Schema.Struct({ value: Schema.String, name: Schema.optional(Schema.String) }))),
});
const Out = Schema.Struct({
  id: Schema.optional(Id),
  method: Schema.optional(Schema.String),
  error: Schema.optional(Schema.Struct({ code: Count, message: Schema.optional(Schema.String) })),
  result: Schema.optional(
    Schema.Struct({
      sessionId: Schema.optional(Schema.String),
      stopReason: Schema.optional(Schema.String),
      usage: Schema.optional(Usage),
      models: Schema.optional(Schema.Struct({ currentModelId: Schema.optional(Schema.String) })),
      configOptions: Schema.optional(Schema.Array(Option)),
    })
  ),
  params: Schema.optional(
    Schema.Struct({
      options: Schema.optional(Schema.Array(Schema.Struct({ optionId: Schema.String }))),
      update: Schema.optional(Schema.Struct({ sessionUpdate: Schema.String, content: Schema.optional(Schema.Json) })),
    })
  ),
});
type Out = typeof Out.Type;
type Option = typeof Option.Type;
const decode = Schema.decodeUnknownSync(Out);
const decodeChunk = Schema.decodeUnknownSync(Schema.Struct({ text: Schema.optional(Schema.String) }));
const failure = (m: Out) => {
  if (m.error) return m.error.message ?? JSON.stringify(m.error);
  const stop = m.result?.stopReason;
  return stop === "end_turn" ? null : stop;
};
const pairs = (o?: Readonly<Record<string, string>>) =>
  Object.entries(o ?? {}).map(([name, value]) => ({ name, value }));
const mcp = (servers?: McpServers) =>
  Object.entries(servers ?? {}).map(([name, s]) =>
    "url" in s
      ? { type: "http", name, url: s.url, headers: pairs(s.headers) }
      : { name, command: s.command, args: s.args ?? [], env: pairs(s.env) }
  );

export class Agy extends Harness<Out> {
  override readonly dedupes: boolean = false;
  usage: Record<string, number> = {};

  override cmd() {
    // WARNING: An isolated HOME alone still triggers macOS Keychain dialogs.
    return {
      cmd: ["agy", "acp", "--dangerously-skip-permissions"],
      env: { AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true" },
      files: this.agent.nativeHooks && { ".gemini/config/hooks.json": JSON.stringify(this.agent.nativeHooks) },
    };
  }

  call = Effect.fn("Agy.call")({ self: this }, function* call(method: string, params: Wire) {
    const r = yield* this.rpc(method, params).pipe(
      Effect.repeat({ times: 39, schedule: Schedule.spaced(100), while: (res) => res.error?.code === -32_000 })
    );
    if (r.error) yield* harnessFailure(`${method}: ${r.error.message ?? JSON.stringify(r.error)}`);
    return r;
  });

  option = Effect.fn("Agy.option")({ self: this }, function* option(configId: string, value: string | undefined) {
    if (value !== undefined) {
      yield* this.call("session/set_config_option", { sessionId: this.io.get("id"), configId, value });
    }
  });

  start = Effect.fn("Agy.start")({ self: this }, function* start(fresh: boolean) {
    if (!fresh) return;
    const t = Date.now();
    yield* this.call("initialize", {
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: "olo", version: "0" },
    });
    const sessionId = this.io.get("id");
    const { model, effort, system } = this.agent;
    const _meta = system === undefined ? undefined : { antigravity: { systemPrompt: { append: system } } };
    const params = { sessionId, cwd: this.cwd, mcpServers: mcp(this.agent.mcp), _meta };
    const resumed = sessionId !== undefined;
    const r = yield* this.call(resumed ? "session/resume" : "session/new", params);
    if (!resumed) {
      if (r.result?.sessionId === undefined) yield* harnessFailure("session: no id");
      this.io.set("id", r.result?.sessionId);
      this.catalog(r);
    }
    const current = (id: string) => r.result?.configOptions?.find((o) => o.id === id)?.currentValue;
    if (model !== current("model")) yield* this.option("model", model);
    if (effort !== current("thought_level")) yield* this.option("thought_level", effort);
    this.io.emit({
      type: "agent.ready",
      runtime: "agy",
      provider: "google",
      model: model ?? r.result?.models?.currentModelId ?? null,
      startup_ms: Date.now() - t,
      resumed,
    });
  });

  apply = Effect.fn("Agy.apply")({ self: this }, function* apply(next: Agent) {
    if (next.model !== this.agent.model) yield* this.option("model", next.model);
    if (next.effort !== this.agent.effort) yield* this.option("thought_level", next.effort);
  });

  send = Effect.fn("Agy.send")({ self: this }, function* send(m: Send) {
    if (!this.running) this.usage = {};
    const prompt = [{ type: "text", text: m.text }];
    yield* this.io.write({
      jsonrpc: "2.0",
      id: m.key,
      method: "session/prompt",
      params: { sessionId: this.io.get("id"), prompt },
    });
    this.begin();
  });

  interrupt = Effect.fn("Agy.interrupt")({ self: this }, function* interrupt() {
    yield* this.io.write({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: this.io.get("id") } });
  });

  override complete(result: Done) {
    if (this.running) for (const key of this.io.inFlight()) this.io.ack(key);
    super.complete(result);
  }

  done(m: Out, key: string) {
    this.io.ack(key);
    for (const [k, v] of Object.entries(m.result?.usage ?? {})) this.usage[k] = (this.usage[k] ?? 0) + v;
    if (this.io.inFlight().length) return;
    const u = this.usage;
    this.complete({
      error: failure(m),
      tokens: {
        input: (u.inputTokens ?? 0) + (u.cachedReadTokens ?? 0) + (u.cachedWriteTokens ?? 0),
        output: (u.outputTokens ?? 0) + (u.thoughtTokens ?? 0),
        cache_read: u.cachedReadTokens ?? 0,
        cache_write: u.cachedWriteTokens ?? 0,
      },
    });
  }

  catalog(m: Out) {
    const options = m.result?.configOptions ?? [];
    const pick = (id: string) => options.find((o) => o.id === id);
    const efforts = (pick("thought_level")?.options ?? []).map((o) => o.value);
    const effort = pick("thought_level")?.currentValue;
    const current = pick("model")?.currentValue;
    const models = (pick("model")?.options ?? []).map((o) => ({
      id: o.value,
      name: o.name ?? o.value,
      efforts,
      default: o.value === current,
      effort,
    }));
    if (models.length > 0) this.io.models(models);
  }

  line = Effect.fn("Agy.line")({ self: this }, function* line(raw: Schema.Json) {
    const m = decode(raw);
    if (m.id !== undefined && m.method === undefined) {
      if (typeof m.id === "string" && this.running) this.done(m, m.id);
      else this.resolve(m.id, m);
      return;
    }
    if (m.id !== undefined) {
      const optionId = m.params?.options?.[0]?.optionId;
      yield* this.io.write({ jsonrpc: "2.0", id: m.id, result: { outcome: { outcome: "selected", optionId } } });
      return;
    }
    const kind = m.params?.update?.sessionUpdate;
    if (kind === "agent_message_chunk" || kind === "agent_thought_chunk" || kind === "tool_call") this.markFirst();
    if (kind === "agent_message_chunk") this.text += decodeChunk(m.params?.update?.content).text ?? "";
    else if (kind === undefined || !QUIET.has(kind)) this.io.emit({ type: "agent.output", message: raw });
  });
}
