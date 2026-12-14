import { context, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import type { Context, Span, Tracer } from "@opentelemetry/api";
import type { Schema } from "effect";

import type { Agent, EventPage, RecordedEvent } from "./api.ts";

type Event = typeof RecordedEvent.Type;
type Rejected = Extract<Event, { type: "thread.error" }>;
type Completed = Extract<Event, { type: "turn.completed" }>;
interface Prompt {
  text: string;
  parent: Context;
}
interface Tool {
  name: string;
  start: number;
  input?: Schema.Json;
  end?: number;
  output?: Schema.Json;
  failed?: boolean;
}

const list = (v?: Schema.Json): v is ReadonlyArray<Schema.Json> => Array.isArray(v);
const empty: Schema.JsonObject = {};
const obj = (v?: Schema.Json) => (v !== null && typeof v === "object" && !list(v) ? v : empty);
const text = (v?: Schema.Json) => (typeof v === "string" ? v : undefined);
const value = (v?: Schema.Json) => text(v) ?? JSON.stringify(v);
const message = (role: string, content: string) => ({ role, parts: [{ type: "text", text: content }] });

type Tools = Map<string, Tool>;
const codex = (tools: Tools, item: Schema.JsonObject, t: number, done: boolean) => {
  const { id, type } = item;
  if (
    typeof id !== "string" ||
    typeof type !== "string" ||
    !["commandExecution", "mcpToolCall", "fileChange", "dynamicToolCall", "webSearch"].includes(type)
  ) {
    return;
  }
  const tool = tools.get(id) ?? { name: text(item.tool) ?? type, start: t };
  tool.input = item.command ?? item.arguments ?? item.changes ?? item.query ?? tool.input;
  if (done) {
    tool.end = t;
    tool.output = item.aggregatedOutput ?? item.result ?? item.error ?? item.contentItems ?? item.status;
    tool.failed =
      item.status === "failed" || item.status === "declined" || item.success === false || Boolean(item.exitCode);
  }
  tools.set(id, tool);
};

const agy = (tools: Tools, update: Schema.JsonObject, t: number) => {
  const id = update.toolCallId;
  if (typeof id !== "string") return;
  const tool = tools.get(id) ?? { name: text(update.name) ?? text(update.kind) ?? "tool", start: t };
  tool.input = update.rawInput ?? update.args ?? tool.input;
  if (update.status === "completed" || update.status === "failed") {
    tool.end = t;
    tool.output = update.rawOutput ?? update.content;
    const exit = obj(update.rawOutput).exit_code;
    tool.failed = update.status === "failed" || (typeof exit === "number" && exit !== 0);
  }
  tools.set(id, tool);
};

const native = (tools: Tools, raw: Schema.Json, t: number) => {
  const m = obj(raw);
  const params = obj(m.params);
  if (m.method === "item/started" || m.method === "item/completed") {
    codex(tools, obj(params.item), t, m.method === "item/completed");
  }
  if (m.method === "session/update") agy(tools, obj(params.update), t);
  const reply = obj(m.message);
  if (list(reply.content)) {
    for (const block of reply.content) {
      const part = obj(block);
      if (part.type === "tool_use" && typeof part.id === "string" && typeof part.name === "string") {
        tools.set(part.id, { name: part.name, input: part.input, start: t });
      }
      if (part.type === "tool_result" && typeof part.tool_use_id === "string") {
        const tool = tools.get(part.tool_use_id);
        if (tool) Object.assign(tool, { end: t, output: part.content, failed: part.is_error === true });
      }
    }
  }
  return m.type === "assistant" && typeof m.parent_tool_use_id !== "string" ? text(reply.model) : undefined;
};

const fail = (span: Span, type: string, reason: string) => {
  span.setAttribute("error.type", type);
  span.setStatus({ code: SpanStatusCode.ERROR, message: reason });
  span.recordException(reason);
};

const usage = (agent: Agent, inputs: Array<Prompt>, data: Completed["data"], start: number) => {
  const { ttft_ms, result, tokens, cost_usd } = data;
  return {
    "gen_ai.system_instructions":
      agent.system === undefined ? undefined : JSON.stringify([{ type: "text", text: agent.system }]),
    "gen_ai.input.messages": JSON.stringify(inputs.map((p) => message("user", p.text))),
    "gen_ai.output.messages":
      result === null ? undefined : JSON.stringify([{ ...message("assistant", result), finish_reason: "stop" }]),
    "gen_ai.usage.cost": cost_usd ?? undefined,
    "braintrust.metrics.cost": cost_usd ?? undefined,
    "gen_ai.usage.input_tokens": tokens?.input,
    "gen_ai.usage.output_tokens": tokens?.output,
    "gen_ai.usage.cache_read.input_tokens": tokens?.cache_read,
    "gen_ai.usage.cache_write.input_tokens": tokens?.cache_write,
    "langfuse.observation.completion_start_time":
      ttft_ms === null ? undefined : new Date(start + ttft_ms).toISOString(),
    "braintrust.metrics.time_to_first_token": ttft_ms === null ? undefined : ttft_ms / 1000,
  };
};

const observeThread = (tracer: Tracer, first: Event) => {
  if (first.type !== "thread.created") throw new Error("Start tracing at thread.created");
  const { id: thread, host } = first.data;
  let { agent } = first.data;
  let { model } = agent;
  let provider: string | undefined;
  let start: number | undefined;
  let last = 0;
  const prompts = new Map<string, Prompt>();
  const tools = new Map<string, Tool>();

  const complete = ({ type, seq, t, data }: Completed | Rejected) => {
    const error = type === "thread.error" ? data.message : data.error;
    const result = type === "thread.error" ? null : data.result;
    const ids = data.messages ?? [];
    const inputs = ids.flatMap((id) => prompts.get(id) ?? []);
    for (const id of ids) prompts.delete(id);
    const parent = inputs[0]?.parent ?? context.active();
    const startTime = type === "thread.error" ? t : (start ?? t - data.duration_ms);
    const common = {
      "gen_ai.conversation.id": thread,
      "olo.host.id": host,
      "gen_ai.agent.name": agent.harness,
      "gen_ai.provider.name": provider,
      "olo.turn.seq": seq,
      "olo.message.ids": [...ids],
    };
    const turn = tracer.startSpan(
      `invoke_agent ${agent.harness}`,
      {
        startTime,
        kind: SpanKind.CLIENT,
        attributes: {
          ...common,
          "gen_ai.operation.name": "invoke_agent",
          "openinference.span.kind": "AGENT",
          "input.value": inputs.map((p) => p.text).join("\n"),
          "output.value": result ?? undefined,
        },
      },
      parent
    );
    if (error !== null) fail(turn, "agent.error", error);
    if (type === "thread.error") return turn.end(t);
    const child = trace.setSpan(parent, turn);
    for (const [id, tool] of tools) {
      const span = tracer.startSpan(
        `execute_tool ${tool.name}`,
        {
          startTime: tool.start,
          attributes: {
            ...common,
            "gen_ai.operation.name": "execute_tool",
            "gen_ai.tool.name": tool.name,
            "gen_ai.tool.call.id": id,
            "openinference.span.kind": "TOOL",
            "input.value": value(tool.input),
            "output.value": value(tool.output),
          },
        },
        child
      );
      if (tool.failed === true) fail(span, "tool.error", "Tool failed");
      if (tool.end === undefined) span.setAttribute("olo.incomplete", true);
      span.end(tool.end ?? t);
    }
    if (result === null && !data.tokens) return turn.end(t);
    const summary = tracer.startSpan(
      `chat ${model ?? agent.harness} (turn total)`,
      {
        startTime,
        attributes: {
          ...common,
          "gen_ai.operation.name": "chat",
          "gen_ai.request.model": model,
          ...usage(agent, inputs, data, startTime),
        },
      },
      child
    );
    if (error !== null) fail(summary, "turn.error", error);
    summary.end(t);
    turn.end(t);
  };

  return (e: Event, parent: Context) => {
    if (thread !== e.thread) throw new Error("Use traceEvents for a cross-thread feed");
    if (e.seq <= last) return;
    last = e.seq;
    if (e.type === "message") prompts.set(e.data.id, { text: e.data.text, parent });
    if (e.type === "agent.updated") {
      ({ agent } = e.data);
      model = agent.model ?? model;
    }
    if (e.type === "agent.ready") {
      ({ provider } = e.data);
      model = e.data.model ?? agent.model;
    }
    if (e.type === "thread.error" && e.data.messages) complete(e);
    if (e.type === "turn.started") start = e.t;
    if (e.type === "agent.output" && start !== undefined) model = native(tools, e.data.message, e.t) ?? model;
    if (e.type === "turn.completed") {
      complete(e);
      tools.clear();
      start = undefined;
    }
  };
};

type Observer = ReturnType<typeof observeThread>;

export const traceThread = (tracer = trace.getTracer("olo")) => {
  let observe: Observer | undefined;
  return (events: ReadonlyArray<Event>, parent = context.active()) => {
    for (const e of events) {
      observe ??= observeThread(tracer, e);
      observe(e, parent);
    }
  };
};

export const traceEvents = (tracer = trace.getTracer("olo")) => {
  const observers = new Map<string, Observer>();
  let cursor = 0;
  return ({ events, next }: EventPage, parent = context.active()) => {
    if (next <= cursor) return;
    for (const event of events) {
      const { thread, type } = event;
      if (type === "thread.ended") {
        observers.delete(thread);
        continue;
      }
      let observe = observers.get(thread);
      if (!observe) {
        observe = observeThread(tracer, event);
        observers.set(thread, observe);
      }
      observe(event, parent);
    }
    cursor = next;
  };
};
