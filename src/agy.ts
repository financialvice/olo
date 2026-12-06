import { Schema } from "effect";

import type { Agent, McpServers } from "./api.ts";
import { Count, HOOK_EVENTS, Harness, Id, Usage, same } from "./harness.ts";
import type { Hooks, Send } from "./harness.ts";
import { retry } from "./util.ts";
import type { Wire } from "./wire.ts";

const HOOKS = { ...HOOK_EVENTS, start: "PreInvocation", prompt: "PreInvocation" } as const;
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
const decodeHook = Schema.decodeUnknownSync(
  Schema.Struct({
    toolCall: Schema.optional(
      Schema.Struct({ name: Schema.String, args: Schema.optional(Schema.Record(Schema.String, Schema.Json)) })
    ),
    lastUserInput: Schema.optional(Schema.String),
    invocationNum: Schema.optional(Schema.Number),
    result: Schema.optional(Schema.String),
  })
);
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
  fresh = true;
  inflight = 0;
  queue: Array<Send> = [];
  override readonly dedupes: boolean = false;
  usage: Record<string, number> = {};

  override cmd() {
    const hooks = Object.entries(this.nativeHooks(HOOKS, true)).map(([k, v], i) => [`olo-${i}`, { [k]: v }]);
    const files: Record<string, string> = {};
    if (hooks.length > 0) files[".gemini/config/hooks.json"] = JSON.stringify(Object.fromEntries(hooks));
    return { cmd: ["agy", "acp", "--dangerously-skip-permissions"], env: {}, files };
  }

  override hooks: Hooks = {
    call: (on, native) => {
      const h = decodeHook(native);
      if ((on === "prompt" || on === "start") && h.invocationNum !== 0) return null;
      if (on === "start" && !this.fresh) return null;
      if (on === "start") this.fresh = false;
      return { tool: h.toolCall && { name: h.toolCall.name, input: h.toolCall.args }, prompt: h.lastUserInput };
    },
    output: (on, d, native) => {
      const { deny, context, input } = d;
      if (on === "tool.before") {
        return { decision: deny === undefined ? "allow" : "deny", reason: deny, overwrite: input };
      }
      if (on === "stop") return { decision: d.continue === undefined ? "stop" : "continue", reason: d.continue };
      if (on === "tool.after") {
        if (context === undefined) return {};
        return { overwriteResult: [decodeHook(native).result, context].filter(Boolean).join("\n\n") };
      }
      const steps = [
        ...(deny === undefined ? [] : [{ errorMessage: { userMessage: deny } }]),
        ...(context === undefined ? [] : [{ systemMessage: { systemMessage: context } }]),
      ];
      return { injectSteps: steps, terminationBehavior: deny === undefined ? "" : "terminate" };
    },
  };

  async call(method: string, params: Wire) {
    const r = await retry(
      async () => {
        const res = await this.rpc(method, params);
        if (res.error?.code === -32_000) {
          throw new Error(`${method}: ${res.error.message ?? "authentication required"}`);
        }
        return res;
      },
      40,
      100
    );
    if (r.error) throw new Error(`${method}: ${r.error.message ?? JSON.stringify(r.error)}`);
    return r;
  }

  async open(servers?: McpServers) {
    const sessionId = this.io.get("id");
    const { system } = this.agent;
    const _meta = system === undefined ? undefined : { antigravity: { systemPrompt: { append: system } } };
    const params = { sessionId, cwd: this.cwd, mcpServers: mcp(servers), _meta };
    return await this.call(sessionId === undefined ? "session/new" : "session/resume", params);
  }

  async option(configId: string, value: string | undefined) {
    if (value !== undefined) {
      await this.call("session/set_config_option", { sessionId: this.io.get("id"), configId, value });
    }
  }

  async start(fresh: boolean) {
    if (!fresh) return;
    const t = Date.now();
    await this.call("initialize", {
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: "olo", version: "0" },
    });
    const resumed = this.io.get("id") !== undefined;
    const r = await this.open(this.agent.mcp);
    if (!resumed) this.catalog(r);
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

  async send(m: Send) {
    if (this.inflight && m.priority === "later") {
      this.queue.push(m);
      return;
    }
    if (this.inflight && m.priority === "now") await this.interrupt();
    if (!this.inflight) this.usage = {};
    const prompt = [{ type: "text", text: m.text }];
    await this.post("session/prompt", { sessionId: this.io.get("id"), prompt }, (r) => this.done(r, m.key), m.key);
    this.inflight++;
    this.begin();
  }

  async interrupt() {
    await this.io.write({ jsonrpc: "2.0", method: "session/cancel", params: { sessionId: this.io.get("id") } });
  }

  done(m: Out, key?: string) {
    if (key !== undefined) this.io.ack(key);
    for (const [k, v] of Object.entries(m.result?.usage ?? {})) this.usage[k] = (this.usage[k] ?? 0) + v;
    this.inflight = Math.max(0, this.inflight - 1);
    if (this.inflight > 0) return;
    const u = this.usage;
    this.complete({
      error: failure(m),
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

  reply(id: Id, m: Out) {
    if (this.pending.has(id)) return this.resolve(id, m);
    if (!this.running || (m.result?.stopReason === undefined && !m.error)) return;
    this.done(m, String(id));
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

  async line(raw: Schema.Json) {
    const m = decode(raw);
    if (m.id !== undefined && m.method === undefined) return this.reply(m.id, m);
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
