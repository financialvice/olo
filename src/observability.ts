import { AsyncLocalStorage } from "node:async_hooks";

import { env, tracing } from "cloudflare:workers";
import { Console, Effect, Predicate } from "effect";

const write = { debug: Console.debug, info: Console.info, warn: Console.warn, error: Console.error };
const levels = { debug: 0, info: 1, warn: 2, error: 3, off: 4 };
type Level = Exclude<keyof typeof levels, "off">;
type Fields = Record<string, number | string | boolean | null | undefined>;
interface RequestFields extends Fields {
  method: string;
  route: string;
  operation?: string;
}
const requests = new AsyncLocalStorage<RequestFields>();
export const annotate = (details: Fields) => {
  const fields = requests.getStore();
  if (fields) Object.assign(fields, details);
};

export const log = (level: Level, event: string, fields: Fields = {}) => {
  if (levels[level] < levels[env.LOG_LEVEL]) return;
  const active = tracing.getActiveSpan();
  const span = active?.isTraced === true ? active.spanContext() : undefined;
  Effect.runSync(
    write[level]({
      event,
      level,
      version: env.VERSION.id,
      trace_id: span?.traceId,
      span_id: span?.spanId,
      ...requests.getStore(),
      ...fields,
    })
  );
};

export const report = (event: string, cause: unknown, fields: Fields = {}) => {
  const error = cause instanceof Error ? cause : undefined;
  const detail = Predicate.isObject(cause) ? cause : undefined;
  log("error", event, {
    ...fields,
    error_type: typeof detail?._tag === "string" ? detail._tag : (error?.name ?? typeof cause),
    remote: detail?.remote === true || undefined,
    retryable: detail?.retryable === true || undefined,
    overloaded: detail?.overloaded === true || undefined,
    stack: error?.stack
      ?.split("\n")
      .filter((line) => line.trimStart().startsWith("at "))
      .slice(0, 8)
      .join("\n"),
  });
};

export const requestDetails = (group: string, name: string, route: string, id?: string) => {
  const fields = requests.getStore();
  if (!fields) return;
  fields.operation = `${group}.${name}`;
  fields.route = route;
  if ((group === "threads" || group === "hosts") && id !== undefined && /^[\w-]{1,64}$/u.test(id)) {
    fields[group.slice(0, -1)] = id;
  }
  tracing.getActiveSpan()?.updateName(`${fields.method} ${route}`);
};

export const observe = (serve: (req: Request) => Promise<Response>) => async (req: Request) => {
  const start = Date.now();
  const requestId = crypto.randomUUID();
  const { pathname } = new URL(req.url);
  const fields: RequestFields = {
    request_id: requestId,
    method: req.method,
    route: ["/connect", "/agent.js", "/openapi.json"].includes(pathname) ? pathname : "unmatched",
  };
  return await requests.run(fields, async () => {
    const span = tracing.getActiveSpan();
    span?.setAttribute("olo.request_id", requestId);
    let response: Response;
    try {
      response = await serve(req);
    } catch (error) {
      report("request.failed", error);
      response = Response.json({ error: "Operation failed" }, { status: 500 });
    }
    const { status } = response;
    span?.setAttribute("http.route", fields.route);
    for (const key of ["operation", "host", "thread", "harness", "error_type"]) {
      const value = fields[key];
      if (typeof value === "string") span?.setAttribute(`olo.${key}`, value);
    }
    if (status >= 500) span?.setStatus({ code: "error" });
    let level: Level = "info";
    if (status >= 500) level = "error";
    else if (status >= 400) level = "warn";
    else if (
      status === 304 ||
      fields.operation === "system.health" ||
      fields.operation === "threads.events" ||
      fields.operation === "threads.activity"
    ) {
      level = "debug";
    }
    log(level, "http.request", { status, duration_ms: Date.now() - start });
    if (status === 101) return response;
    const result = new Response(response.body, response);
    if (fields.operation === "auth.verify" || fields.operation === "keys.mint") {
      result.headers.set("cache-control", "no-store");
    }
    result.headers.set(result.headers.has("x-request-id") ? "x-olo-request-id" : "x-request-id", requestId);
    return result;
  });
};
