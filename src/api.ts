import { ByteSize, Context, Schema, String, Struct } from "effect";
import {
  HttpApi,
  HttpApiEndpoint as Endpoint,
  HttpApiGroup,
  HttpApiMiddleware,
  HttpApiSchema,
  HttpApiSecurity,
  OpenApi,
} from "effect/http-api";

import { compact } from "./openapi.ts";

export const Strings = Schema.Record(Schema.String, Schema.String);
const optional = Schema.optionalKey;
const seconds = Schema.Finite.check(Schema.isGreaterThan(0));
const timeout = optional(seconds.annotate({ description: "Tool timeout in seconds where supported." }));

export const McpServer = Schema.Union([
  Schema.Struct({ url: Schema.String, headers: optional(Strings), timeout }).annotate({ identifier: "HttpMcpServer" }),
  Schema.Struct({
    command: Schema.String,
    args: optional(Schema.Array(Schema.String)),
    env: optional(Strings),
    timeout,
  }).annotate({ identifier: "StdioMcpServer" }),
]).annotate({ identifier: "McpServer" });
export type McpServer = typeof McpServer.Type;
export const McpServers = Schema.Record(Schema.String, McpServer);
export type McpServers = typeof McpServers.Type;

const Live = {
  model: optional(Schema.NonEmptyString.annotate({ description: "Model ID from the account." })),
  effort: optional(Schema.NonEmptyString.annotate({ description: "One of the model’s efforts." })),
  mcp: optional(McpServers.annotate({ description: "Servers by name. Replaces the whole map. Send {} to clear." })),
};
export const HarnessName = Schema.Literals(["claude", "codex", "agy"]);
export type HarnessName = typeof HarnessName.Type;
export const Agent = Schema.Struct({
  harness: HarnessName,
  ...Live,
  system: optional(Schema.String.annotate({ description: "Additional instructions for the thread." })),
  nativeHooks: optional(
    Schema.Record(Schema.String, Schema.Json).annotate({
      description: "Passed as hooks in Codex config or Claude settings. For agy, supply the contents of hooks.json.",
    })
  ),
  dynamicTools: optional(
    Schema.Array(
      Schema.Struct({
        name: Schema.NonEmptyString,
        description: Schema.String,
        inputSchema: Schema.Json,
      })
    ).annotate({ description: "Codex functions handled by the thread’s connected WebSocket." })
  ),
}).annotate({ identifier: "Agent" });
export type Agent = typeof Agent.Type;
export const AgentPatch = Schema.Struct(Live).annotate({ identifier: "AgentPatch" });
export type AgentPatch = typeof AgentPatch.Type;

export const Msg = Schema.Struct({
  text: Schema.NonEmptyString,
  priority: optional(
    Schema.Literals(["now", "next", "later"]).annotate({
      description:
        "now interrupts and skips the queue, next uses native scheduling (default), later waits for its own turn.",
    })
  ),
  id: optional(
    Schema.NonEmptyString.check(Schema.isMaxLength(256)).annotate({
      description: "Reuse to deduplicate retries within this thread.",
    })
  ),
}).annotate({ identifier: "Message" });
export type Msg = typeof Msg.Type;

export const Cred = Schema.Struct({
  harness: Schema.Literals(["claude", "agy"]),
  env: optional(Strings),
  files: optional(Strings.annotate({ description: "Text files keyed by path under the agent’s home directory." })),
}).annotate({ identifier: "Credentials" });
export type Cred = typeof Cred.Type;

export const Reference = Schema.String.check(
  Schema.isPattern(/^[a-zA-Z0-9_-]{1,64}$/u, { message: "Use 1–64 letters (A–Z, a–z), digits, underscores or hyphens" })
);
const directory = Schema.NonEmptyString.check(
  Schema.isMaxLength(4095),
  Schema.makeFilter((s) => !s.includes("\0") || "NUL is not valid in a path")
);
export const FilePath = directory
  .check(
    Schema.isPattern(/^(?!\.{1,2}(?:\/|$))[^/]+(?:\/(?!\.{1,2}(?:\/|$))[^/]+)*$/u, {
      message: "Use a relative path without empty, . or .. segments",
    })
  )
  .annotate({ identifier: "FilePath", description: "Relative path. Encode slashes as %2F in URL parameters." });
export const DEFAULT_IDLE = "5 minutes";
const idleTimeout = Schema.String.check(
  Schema.isPattern(/^(?:infinity|\d{1,6} (?:millis|seconds?|minutes?|hours?|days?))$/u, {
    message: "Use a duration like 5 minutes or infinity",
  })
).annotate({
  identifier: "IdleTimeout",
  description: "Sleep idle compute, e.g. 5 minutes or infinity. Threads resume on demand.",
  default: DEFAULT_IDLE,
});
const providers = ["archil", "e2b", "daytona"] as const;
const provider = Schema.Literals(["cloudflare", ...providers]);
const credential = Schema.Struct({
  apiKey: Schema.NonEmptyString,
  url: optional(
    Schema.NonEmptyString.annotate({
      description: "Private Olo Worker origin. Cloudflare only. Use a key with scope cloudflare.",
    })
  ),
  region: optional(Schema.NonEmptyString.annotate({ description: "Archil key region. Defaults to aws-us-east-1." })),
});
export type Provider = typeof provider.Type;
export type ProviderKey = typeof credential.Type;
const settings = {
  compute: optional(provider),
  setup: optional(
    Schema.NonEmptyString.annotate({ description: "Shell command run on each new machine before restoring /work." })
  ),
  image: optional(
    Schema.NonEmptyString.annotate({
      description: "Cloudflare binding, Archil OCI image, E2B template or Daytona snapshot.",
    })
  ),
  mount: optional(
    Schema.Struct({ disk: Schema.NonEmptyString, path: optional(FilePath) }).annotate({
      description: "Mount an existing Archil disk ID or subdirectory at /data. Separate from /work.",
    })
  ),
  idleTimeout: optional(idleTimeout),
};
export const Environment = Schema.Struct(settings).annotate({ identifier: "Environment" });
export type Environment = typeof Environment.Type;
const placement = {
  environment: optional(Reference.annotate({ description: "Named environment. Defaults to Cloudflare." })),
  path: optional(FilePath),
  idleTimeout: optional(idleTimeout),
};
export const Kind = Schema.Literals(["container", "remote"]);
export type Kind = typeof Kind.Type;
export const NewHost = Schema.Struct({
  ...placement,
  from: optional(
    Reference.annotate({
      description: "Fork a cloud host’s environment and /work into fresh scratch storage. Threads stay on the source.",
    })
  ),
  kind: optional(Kind.annotate({ default: "container" })),
}).annotate({
  identifier: "NewHost",
});
export const NewThread = Schema.Struct({
  id: optional(
    Reference.annotate({
      description: "Same ID and body return 201. A different body or an ended thread returns 409.",
    })
  ),
  ...placement,
  host: optional(Reference.annotate({ description: "Existing host ID. Omit for a new cloud host." })),
  cwd: optional(
    directory.annotate({
      description:
        "Absolute or relative to the host work directory. Defaults to . on a new host and threads/{id} on an existing host.",
    })
  ),
  agent: Agent,
  account: optional(Reference.annotate({ description: "Account name. Defaults to the harness name." })),
  input: optional(
    Schema.NonEmptyString.annotate({ description: "Queued once, even on retry. Omit to defer startup." })
  ),
}).annotate({
  identifier: "NewThread",
  examples: [{ agent: { harness: "codex" }, input: "List your tools" }],
});
export type NewThread = typeof NewThread.Type;
const scope = optional(
  Schema.Literal("cloudflare").annotate({ description: "Containers and R2 only. Omit for a full account key." })
);
export const NewKey = Schema.Struct({ name: optional(Schema.String.check(Schema.isMaxLength(80))), scope });
export const Exec = Schema.Struct({
  cmd: Schema.NonEmptyString,
  stdin: optional(Schema.String.annotate({ description: "Text piped to the command, e.g. cat > file.txt." })),
  checkpoint: optional(
    Schema.Boolean.annotate({
      default: true,
      description: "Set false for faster reads. Skips saving files after this command.",
    })
  ),
  id: optional(
    Schema.NonEmptyString.annotate({
      description:
        "Retry key per host or thread. Last 256 commands survive sleep. Large outputs may be unavailable on replay.",
    })
  ),
}).annotate({ identifier: "Command" });
export type Exec = typeof Exec.Type;
export const Restart = Schema.Struct({ account: optional(Reference) });

const nullable = Schema.NullOr(Schema.String);
const ms = Schema.Finite;
const id = { id: Schema.NonEmptyString };
const strings = Schema.Array(Schema.String);
export const Model = Schema.Struct({
  ...id,
  name: Schema.String,
  efforts: strings,
  default: optional(Schema.Boolean),
  effort: Schema.optional(Schema.String),
}).annotate({ identifier: "Model" });
export type Model = typeof Model.Type;
const Tokens = Schema.Struct({
  input: Schema.Finite,
  output: Schema.Finite,
  cache_read: Schema.Finite,
  cache_write: Schema.Finite,
}).annotate({
  identifier: "TokenUsage",
  description: "Turn totals. Input includes cache reads and writes. Output includes reasoning.",
});
export type Tokens = typeof Tokens.Type;

const location = { ...id, host: Schema.String, cwd: Schema.String };
const created = { ...location, agent: Agent, account: Schema.String };
const updated = { agent: Agent, ms };
const sequence = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)).annotate({ identifier: "Sequence" });
const entry = <const T extends string, S extends Schema.Top>(type: T, data: S) =>
  Schema.Struct({ thread: Schema.String, seq: sequence, t: Schema.Finite, type: Schema.Literal(type), data }).annotate({
    identifier: `${String.pascalCase(type)}Event`,
  });
const event = <const T extends string, const F extends Schema.Struct.Fields>(type: T, fields: F) =>
  entry(type, Schema.Struct(fields));
export const RecordedEvent = Schema.Union([
  event("thread.created", created),
  event("message", { ...Msg.fields, ...id }),
  event("host.ready", { ms }),
  event("host.disconnected", {}),
  event("host.reconnected", {}),
  event("agent.ready", {
    runtime: Schema.String,
    provider: Schema.String,
    model: nullable,
    startup_ms: ms,
    resumed: Schema.Boolean,
  }),
  event("agent.updated", { ...updated, account: optional(Schema.String) }),
  event("agent.output", { message: Schema.Json }),
  event("agent.stdout", { line: Schema.String }),
  event("agent.exited", { reason: Schema.String }),
  event("mcp.status", { server: Schema.String, status: Schema.String, error: nullable }),
  event("turn.started", {}),
  event("turn.completed", {
    messages: optional(strings.annotate({ description: "Message IDs for this turn, if known." })),
    result: nullable,
    error: nullable,
    duration_ms: ms,
    ttft_ms: Schema.NullOr(ms),
    cost_usd: Schema.NullOr(Schema.Finite).annotate({ description: "Harness estimate for this turn when available." }),
    tokens: Schema.NullOr(Tokens),
  }),
  event("thread.idle", {}),
  event("thread.error", {
    message: Schema.String,
    messages: optional(strings.annotate({ description: "IDs rejected before a turn, if any." })),
  }),
  event("thread.ended", {}),
]).annotate({
  identifier: "Event",
  description:
    "seq increases per thread. t is Unix ms. Match message IDs via data.messages on turn.completed or thread.error. Completed turns report data.error (null on success) and data.tokens.cache_read when available. thread.idle means no queued or active work.",
});
type Flatten<A> = A extends { type: infer T; data: infer D } ? { type: T } & D : never;
export type Event = Flatten<typeof RecordedEvent.Type>;

export const Account = Schema.Struct({
  name: Reference,
  harness: HarnessName,
  models: Schema.Array(Model),
  env: strings,
  files: strings,
}).annotate({
  identifier: "Account",
});
const createdAt = optional(Schema.Finite.annotate({ description: "Creation time on list entries." }));
export const Host = Schema.Struct({
  created: createdAt,
  pause_ms: optional(ms.annotate({ description: "Elapsed time on pause." })),
  ...id,
  kind: Kind,
  ...placement,
  compute: optional(provider),
  image: optional(Schema.NonEmptyString),
  idleAt: Schema.NullOr(Schema.Finite).annotate({
    description: "Scheduled sleep time in Unix milliseconds, or null when busy or exempt.",
  }),
  managed: Schema.Boolean.annotate({ description: "Released when its last thread ends." }),
  running: Schema.Boolean.annotate({ description: "Cloud machine running or remote host connected." }),
  connected: Schema.Boolean.annotate({ description: "Host server is online." }),
  paused: Schema.Boolean.annotate({ description: "Asleep until the next use." }),
  cwd: nullable,
  hostname: nullable,
  platform: nullable,
  arch: nullable,
  version: Schema.String.annotate({ description: "Olo Worker version." }),
}).annotate({ identifier: "Host" });
export const ThreadSummary = Schema.Struct({
  created: Schema.Finite,
  ...created,
  agent: Schema.Struct(Struct.pick(Agent.fields, ["harness", "model", "effort"])),
  status: Schema.Literals(["active", "ended"]),
  running: Schema.Boolean.annotate({ description: "A message is queued or a turn is in progress." }),
  title: nullable,
  updated: Schema.Finite,
}).annotate({ identifier: "ThreadSummary" });
export type ThreadSummary = typeof ThreadSummary.Type;
export const Thread = Schema.Struct({
  ...ThreadSummary.fields,
  agent: Agent,
  connected: Schema.Boolean.annotate({ description: "Attached to the agent process." }),
  waiting: Schema.Boolean.annotate({ description: "Waiting for the host to reconnect." }),
  version: Schema.String.annotate({ description: "Olo Worker version." }),
}).annotate({ identifier: "Thread" });
const key = { ...id, name: nullable };
export const Key = Schema.Struct({ ...key, scope, created: Schema.Finite }).annotate({ identifier: "Key" });
const ok = Schema.Struct({ ok: Schema.Boolean }).annotate({ identifier: "Ack", description: "Operation acknowledged" });
const text = Schema.String.pipe(HttpApiSchema.asText());
const createdStatus = HttpApiSchema.status(201);
const tagged = Schema.TaggedError;
const problem = <const T extends string>(tag: T, httpApiStatus: number, description: string) =>
  class Problem extends tagged<Problem>()(tag, { error: Schema.String }, { httpApiStatus, description }) {
    override get message() {
      return this.error;
    }
  };
export const Invalid = problem("Invalid", 400, "Invalid request");
export const Unauthorized = problem("Unauthorized", 401, "Missing or invalid credentials");
export const Forbidden = problem("Forbidden", 403, "Owner access required");
export const Missing = problem("Missing", 404, "Resource not found");
export const Conflict = problem("Conflict", 409, "Operation unavailable in the current state");
export const RateLimited = problem("RateLimited", 429, "Too many requests");
export const Unavailable = problem("Unavailable", 503, "Service unavailable");
export const Internal = problem("Internal", 500, "Internal error");

export class Principal extends Context.Service<Principal, string>()("olo/Principal") {}
export class Auth extends HttpApiMiddleware.Service<Auth, { provides: Principal }>()("olo/Auth", {
  security: {
    bearer: HttpApiSecurity.bearer,
  },
  error: [Unauthorized, Missing, Conflict, Unavailable, Internal],
}) {}
export class Validate extends HttpApiMiddleware.Service<Validate>()("olo/Validate", {
  error: [Invalid, Unavailable, Internal],
}) {}

export class Observe extends HttpApiMiddleware.Service<Observe>()("olo/Observe") {}
export class PublicLimit extends HttpApiMiddleware.Service<PublicLimit>()("olo/PublicLimit", {
  error: [RateLimited, Unavailable, Internal],
}) {}

const pathId = (description: string) => ({ id: Reference.annotate({ description }) });
const keyId = pathId("Public ID from the key list.");
const hostId = pathId("Host ID returned by host or thread creation.");
const threadId = pathId("Thread ID returned by thread creation.");
const issuedKey = Schema.Struct({ ...key, key: Schema.String })
  .annotate({ identifier: "IssuedKey" })
  .pipe(createdStatus);
const challenge = Schema.String.check(Schema.isUUID());
export const Email = Schema.String.check(
  Schema.isMaxLength(254),
  Schema.isPattern(/^[a-z0-9._%+'-]{1,64}@[a-z0-9-]+(?:\.[a-z0-9-]+)+$/iu)
);
export const Code = Schema.String.check(Schema.isPattern(/^\d{6}$/u));
const proof = { id: challenge, code: Code };
const session = Schema.Struct({ email: Email, owner: Schema.Boolean });
const Login = HttpApiGroup.make("auth")
  .annotate(OpenApi.Description, "Hosted sign-up and sign-in. Private deployments use the owner key.")
  .add(
    Endpoint.post("code", "/auth/code", {
      payload: Schema.Struct({
        email: Email,
      }),
      success: Schema.Struct({ id: challenge }),
    }).annotate(OpenApi.Summary, "Email a six-digit code valid for ten minutes"),
    Endpoint.post("verify", "/auth/verify", {
      payload: Schema.Struct({
        ...proof,
        name: optional(Schema.String.check(Schema.isMaxLength(80))),
      }),
      success: issuedKey,
      error: Unauthorized,
    }).annotate(OpenApi.Summary, "Exchange the request ID and code for a revocable bearer key"),
    Endpoint.post("signIn", "/auth/session", {
      payload: Schema.Struct({ ...proof, email: Email }),
      success: session,
      error: Unauthorized,
    }).annotate(OpenApi.Summary, "Start a 30-day browser session on this origin"),
    Endpoint.get("session", "/auth/session", { success: Schema.NullOr(session) }).annotate(
      OpenApi.Summary,
      "Current browser sign-in or null"
    ),
    Endpoint.delete("signOut", "/auth/session", { success: ok, error: Unauthorized }).annotate(
      OpenApi.Summary,
      "Sign out this browser"
    )
  )
  .middleware(Validate)
  .middleware(PublicLimit);
const Keys = HttpApiGroup.make("keys")
  .annotate(
    OpenApi.Description,
    "By default keys have full account access, including creating keys and running shell commands."
  )
  .add(
    Endpoint.get("list", "/keys", { success: Schema.Array(Key) }).annotate(
      OpenApi.Summary,
      "List keys without secrets"
    ),
    Endpoint.post("mint", "/keys", {
      payload: [NewKey, Schema.Null],
      success: issuedKey,
    }).annotate(OpenApi.Summary, "Mint a key and reveal its secret once"),
    Endpoint.delete("revoke", "/keys/:id", { params: keyId, success: ok }).annotate(
      OpenApi.Summary,
      "Revoke this key only"
    )
  );
const name = { name: Reference.annotate({ description: "Account name, e.g. codex." }) };
const extra = Schema.Record(Schema.String, Schema.Json);
export const CodexLogin = Schema.StructWithRest(
  Schema.Struct({
    auth_mode: Schema.Literal("chatgpt"),
    tokens: Schema.StructWithRest(
      Schema.Struct({
        access_token: Schema.NonEmptyString,
        refresh_token: Schema.NonEmptyString,
        account_id: Schema.NonEmptyString,
        oauth_provenance: optional(
          Schema.NullOr(Schema.StructWithRest(Schema.Struct({ client_id: Schema.NonEmptyString }), [extra]))
        ),
      }),
      [extra]
    ),
    last_refresh: optional(Schema.NullOr(Schema.String)),
  }),
  [extra]
).annotate({
  identifier: "CodexLogin",
  description: "Fresh auth.json from a dedicated ChatGPT sign-in. Do not reuse an active login.",
});
const app = {
  app: Reference.annotate({
    description: "Stable app name. Each has its own ChatGPT sign-in.",
  }),
};
export const Callback = Schema.Struct({
  state: Schema.NonEmptyString,
  code: Schema.NonEmptyString,
  client_id: optional(Schema.NonEmptyString),
});
const planModel = Schema.StructWithRest(
  Schema.Struct({ slug: Schema.String, display_name: Schema.String, visibility: Schema.String }),
  [extra]
);
export const PlanModels = Schema.Struct({ models: Schema.Array(planModel) });
const sdkModel = Schema.Struct({
  id: Schema.String,
  object: Schema.Literal("model"),
  owned_by: Schema.String,
  created: Schema.Int,
});
const direct = Schema.StructWithRest(
  Schema.Struct({
    model: Schema.NonEmptyString,
    input: Schema.Union([Schema.String, Schema.Array(Schema.Json.annotate({ title: "Input item" }))]),
    stream: optional(Schema.Literal(true)),
    store: optional(Schema.Literal(false)),
  }),
  [extra]
);
const OpenAI = HttpApiGroup.make("openai")
  .annotate(
    OpenApi.Description,
    "ChatGPT plan usage. Set your OpenAI SDK base URL to /openai/{app}/v1 and use your Olo key."
  )
  .add(
    Endpoint.post("start", "/openai/:app/login", {
      params: app,
      payload: Schema.Struct({ port: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_535 })) }),
      success: Schema.Struct({ url: Schema.String }),
    }).annotate(OpenApi.Summary, "Start sign-in with a loopback listener on 127.0.0.1"),
    Endpoint.put("finish", "/openai/:app/login", {
      params: app,
      payload: Callback,
      success: ok,
    }).annotate(OpenApi.Summary, "Complete sign-in with the /auth/callback parameters"),
    Endpoint.get("models", "/openai/:app/v1/models", {
      params: app,
      success: Schema.Struct({ ...PlanModels.fields, object: Schema.Literal("list"), data: Schema.Array(sdkModel) }),
    })
      .annotate(OpenApi.Summary, "List models available on this ChatGPT plan")
      .annotate(
        OpenApi.Description,
        "Read native metadata from models or visible SDK entries from data. Both keep plan order. Unknown dates use created = 0."
      ),
    Endpoint.post("responses", "/openai/:app/v1/responses", {
      params: app,
      payload: direct,
      success: Schema.String.pipe(HttpApiSchema.asText({ contentType: "text/event-stream" })),
    })
      .annotate(OpenApi.Summary, "Stream a Responses API request without creating a thread")
      .annotate(
        OpenApi.Description,
        "Accepts OpenAI fields. String input becomes a user message. Send history with each request. Always stream, never store."
      )
  );
export const LoginStatus = Schema.Literals(["valid", "missing", "expired", "rejected", "unavailable"]).annotate({
  description: "Expired or rejected requires sign-in. Unavailable means the check was inconclusive.",
});
const Accounts = HttpApiGroup.make("accounts")
  .annotate(OpenApi.Description, "Named logins for agents. Credential values are write-only.")
  .add(
    Endpoint.get("list", "/accounts", { success: Schema.Array(Account) }).annotate(
      OpenApi.Summary,
      "List accounts and models"
    ),
    Endpoint.get("get", "/accounts/:name", { params: name, success: Account }).annotate(
      OpenApi.Summary,
      "Get an account’s model and effort options"
    ),
    Endpoint.post("check", "/accounts/:name/check", {
      params: name,
      success: Schema.Struct({ status: LoginStatus }),
    }).annotate(OpenApi.Summary, "Check sign-in with one short cloud turn (uses quota)"),
    Endpoint.put("put", "/accounts/:name", {
      params: name,
      query: {
        verify: optional(
          Schema.Literal("true").annotate({
            description:
              "Check Claude Code or Antigravity with one short cloud turn first. Codex always verifies by refreshing.",
          })
        ),
      },
      payload: Schema.Union([CodexLogin, Cred]),
      success: Account,
    }).annotate(OpenApi.Summary, "Set a native login for all hosts"),
    Endpoint.delete("remove", "/accounts/:name", { params: name, success: ok }).annotate(
      OpenApi.Summary,
      "Forget a native login. Running processes may retain credentials."
    )
  );
const output = Schema.Struct({ code: Schema.Int, out: Schema.String }).annotate({
  identifier: "CommandResult",
  description: "Exit code and combined stdout and stderr. Check code even on HTTP 200.",
});
const named = { name: Reference };
const namedEnvironment = Schema.Struct({ ...named, ...settings }).annotate({ identifier: "NamedEnvironment" });
const Environments = HttpApiGroup.make("environments")
  .annotate(OpenApi.Description, "Defaults for new hosts. Existing hosts retain their settings.")
  .add(
    Endpoint.get("list", "/environments", { success: Schema.Array(namedEnvironment) }).annotate(
      OpenApi.Summary,
      "List environments"
    ),
    Endpoint.put("put", "/environments/:name", {
      params: named,
      payload: Environment,
      success: namedEnvironment,
    }).annotate(OpenApi.Summary, "Create or replace an environment"),
    Endpoint.delete("remove", "/environments/:name", { params: named, success: ok }).annotate(
      OpenApi.Summary,
      "Remove settings and keep files"
    ),
    Endpoint.get("providers", "/providers", { success: Schema.Array(provider) }).annotate(
      OpenApi.Summary,
      "List connected providers without secrets"
    ),
    Endpoint.put("connect", "/providers/:provider", {
      params: { provider },
      payload: credential,
      success: ok,
    }).annotate(
      OpenApi.Summary,
      "Connect compute. Cloudflare includes R2. Archil and E2B create a matching environment if absent."
    ),
    Endpoint.delete("disconnect", "/providers/:provider", {
      params: { provider },
      success: ok,
    }).annotate(OpenApi.Summary, "Remove a compute key after releasing its hosts")
  );
const bytes = Schema.Uint8Array.pipe(HttpApiSchema.asUint8Array());
const pathParam = { path: FilePath };
const Files = HttpApiGroup.make("files")
  .annotate(OpenApi.Description, "Persistent files at the last checkpoint. Hosts work on a local copy at /work.")
  .add(
    Endpoint.get("list", "/files", {
      query: { path: optional(FilePath) },
      success: Schema.Array(Schema.Struct({ path: Schema.String, bytes: Schema.Finite })),
    }).annotate(OpenApi.Summary, "List files recursively under a directory"),
    Endpoint.get("read", "/files/:path", { params: pathParam, success: bytes }).annotate(
      OpenApi.Summary,
      "Read file bytes"
    ),
    Endpoint.put("write", "/files/:path", { params: pathParam, payload: [bytes, text], success: ok }).annotate(
      OpenApi.Summary,
      "Create or replace an unmounted file"
    ),
    Endpoint.delete("remove", "/files/:path", {
      params: pathParam,
      query: { recursive: optional(Schema.Literal("true").annotate({ description: "Include all descendants." })) },
      success: ok,
    }).annotate(OpenApi.Summary, "Delete an unmounted file or directory")
  );
const Hosts = HttpApiGroup.make("hosts")
  .annotate(
    OpenApi.Description,
    "Many threads can share a host. Use container for cloud or remote for a paired machine."
  )
  .add(
    Endpoint.get("cli", "/cli/:harness", {
      params: { harness: HarnessName },
      query: { host: optional(Reference), account: optional(Reference) },
      success: HttpApiSchema.NoContent.pipe(HttpApiSchema.status(101)),
    })
      .annotate(OpenApi.Summary, "Run a native CLI over WebSocket")
      .annotate(
        OpenApi.Description,
        "Omit host for a disposable cloud machine. Send {args,cwd?,tty?:{cols,rows}}, wait for {ready:true}, then send {stdin}, {eof:true} or {cols,rows}. Receive {stdout}, {stderr}, {exit} or {error}. Streams use base64. Disconnect stops the command."
      ),
    Endpoint.get("list", "/hosts", { success: Schema.Array(Host) }).annotate(
      OpenApi.Summary,
      "List hosts, newest first"
    ),
    Endpoint.post("create", "/hosts", {
      payload: NewHost,
      success: Schema.Struct({
        ...id,
        kind: Kind,
        from: nullable.annotate({ description: "Source host ID for a fork." }),
      }).pipe(createdStatus),
    }).annotate(OpenApi.Summary, "Create a cloud host, fork one or register a remote host"),
    Endpoint.get("get", "/hosts/:id", { params: hostId, success: Host }).annotate(
      OpenApi.Summary,
      "Check host availability"
    ),
    Endpoint.patch("update", "/hosts/:id", {
      params: hostId,
      payload: Schema.Struct({ idleTimeout: placement.idleTimeout, environment: placement.environment }),
      success: Host,
    }).annotate(
      OpenApi.Summary,
      "Reset the idle timeout or switch a stopped host to another environment, keeping files and threads"
    ),
    Endpoint.post("pair", "/hosts/:id/pair", {
      params: hostId,
      success: Schema.Struct({ key: Schema.String }),
    }).annotate(OpenApi.Summary, "Rotate a remote host’s pairing key and disconnect its server"),
    Endpoint.post("pause", "/hosts/:id/pause", {
      params: hostId,
      success: Host,
    }).annotate(OpenApi.Summary, "Save files and stop an idle cloud host until its next use"),
    Endpoint.delete("destroy", "/hosts/:id", { params: hostId, success: ok }).annotate(
      OpenApi.Summary,
      "Remove a host after ending its threads"
    ),
    Endpoint.post("exec", "/hosts/:id/exec", { params: hostId, payload: Exec, success: output }).annotate(
      OpenApi.Summary,
      "Run a shell command in the host work directory"
    )
  );
const prefix = optional(Reference.annotate({ description: "Match thread IDs starting with this string." }));
const numbers = {
  limit: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 500 })).annotate({
    description: "Maximum items per page.",
    default: 100,
  }),
  after: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)).annotate({
    description: "Exclusive cursor. Pass next from the last response.",
    default: 0,
  }),
  wait: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)).annotate({
    description: "Seconds to wait for a match, capped at 55.",
    default: 0,
  }),
};
const limit = optional(numbers.limit);
const listThreads = {
  prefix,
  limit,
  host: optional(Reference.annotate({ description: "Host ID." })),
  harness: optional(HarnessName),
  status: optional(Schema.Literals(["active", "ended", "all"]).annotate({ default: "active" })),
  before: optional(Reference.annotate({ description: "Continue from the last thread ID on the previous page." })),
};
export type ListThreads = Schema.Struct.Type<typeof listThreads>;
const query = {
  limit,
  q: optional(
    Schema.NonEmptyString.check(
      Schema.makeFilter((s) => !s.includes("\0") || "NUL is not a search term"),
      Schema.isMaxLength(256)
    ).annotate({
      description: "Literal substring. Ignores ASCII case.",
    })
  ),
  after: optional(numbers.after),
  wait: optional(numbers.wait),
  types: optional(
    Schema.String.check(Schema.isMaxLength(512)).annotate({
      description: "Comma-separated event names or prefixes, e.g. turn.*,thread.error.",
    })
  ),
};
export type EventQuery = Schema.Struct.Type<typeof query> & { readonly prefix?: string };
const page = Schema.Struct({
  events: Schema.Array(RecordedEvent),
  next: sequence,
  more: Schema.Boolean,
  done: Schema.Boolean,
}).annotate({
  identifier: "EventPage",
  description:
    "Resume the same filters with after=next, even on empty pages. more means another page is ready. done is true only on the final page of an ended thread.",
});
export type EventPage = typeof page.Type;
const Threads = HttpApiGroup.make("threads")
  .annotate(
    OpenApi.Description,
    "A conversation on one host. Threads sharing a directory share edits. Ended threads are read-only. Send large inputs as files (7.5 MB JSON limit)."
  )
  .add(
    Endpoint.get("list", "/threads", {
      query: listThreads,
      success: Schema.Array(ThreadSummary),
    }).annotate(OpenApi.Summary, "List threads, newest first"),
    Endpoint.get("activity", "/events", {
      query: { ...query, prefix },
      success: page,
    })
      .annotate(OpenApi.Summary, "Watch or search across threads")
      .annotate(
        OpenApi.Description,
        "Messages and lifecycle events in arrival order. q filters to matching prompts, replies and errors (scans below 3 characters). For native output and tools use /threads/{id}/events."
      ),
    Endpoint.post("create", "/threads", {
      payload: NewThread,
      success: Schema.Struct(location).pipe(createdStatus),
    }).annotate(OpenApi.Summary, "Start a thread and optionally send its first message"),
    Endpoint.get("get", "/threads/:id", { params: threadId, success: Thread }).annotate(
      OpenApi.Summary,
      "Get thread settings and runtime state"
    ),
    Endpoint.patch("update", "/threads/:id", {
      params: threadId,
      payload: AgentPatch,
      success: Schema.Struct(updated),
    }).annotate(OpenApi.Summary, "Change model, effort or MCP servers"),
    Endpoint.get("codex", "/threads/:id/codex", {
      params: threadId,
      success: HttpApiSchema.NoContent.pipe(HttpApiSchema.status(101)),
    })
      .annotate(OpenApi.Summary, "Connect a Codex WebSocket")
      .annotate(
        OpenApi.Description,
        "One trusted client with host access. Send {id, method, params} without threadId. Olo manages initialization, credentials and thread lifecycle. Types in olo/codex."
      ),
    Endpoint.get("events", "/threads/:id/events", {
      params: threadId,
      query,
      success: page,
    })
      .annotate(OpenApi.Summary, "Replay or follow a thread, including native agent output")
      .annotate(
        OpenApi.Description,
        "q searches event JSON up to 7.5 MB. Use types=message,turn.completed for just the conversation."
      ),
    Endpoint.post("message", "/threads/:id/messages", {
      params: threadId,
      payload: Msg,
      success: Schema.Struct(id).pipe(HttpApiSchema.status(202)),
    }).annotate(OpenApi.Summary, "Queue a message, starting the agent if needed"),
    Endpoint.post("interrupt", "/threads/:id/interrupt", { params: threadId, success: ok }).annotate(
      OpenApi.Summary,
      "Cancel the current turn or pending startup"
    ),
    Endpoint.post("close", "/threads/:id/close", { params: threadId, success: ok }).annotate(
      OpenApi.Summary,
      "Stop the agent, cancel queued messages and keep the thread resumable"
    ),
    Endpoint.post("restart", "/threads/:id/restart", {
      params: threadId,
      payload: [Restart, Schema.Null],
      success: ok,
    }).annotate(OpenApi.Summary, "Restart the agent, optionally switching accounts"),
    Endpoint.delete("end", "/threads/:id", { params: threadId, success: ok }).annotate(
      OpenApi.Summary,
      "End the thread, keeping history and releasing unused managed compute"
    ),
    Endpoint.post("exec", "/threads/:id/exec", { params: threadId, payload: Exec, success: output }).annotate(
      OpenApi.Summary,
      "Run a shell command in the thread directory"
    )
  );

export const FeedbackText = Schema.String.check(Schema.isMaxLength(4000), Schema.isPattern(/\S/u)).annotate({
  identifier: "FeedbackText",
  description:
    "Include as much context as possible. For bugs, give steps to reproduce, expected vs actual behavior, environment and X-Request-Id. Remove credentials.",
});
const FeedbackItem = Schema.Struct({
  ...id,
  created: Schema.Finite,
  text: Schema.String,
  files: optional(Schema.Array(Schema.Struct({ ...id, name: Schema.String, type: Schema.String, bytes: Schema.Int }))),
});
export type FeedbackItem = typeof FeedbackItem.Type;
const Feedback = HttpApiGroup.make("feedback")
  .annotate(OpenApi.Description, "Report bugs or suggest improvements to the Olo maintainer.")
  .add(
    Endpoint.post("submit", "/feedback", {
      payload: [
        Schema.Struct({ text: FeedbackText }),
        Schema.Struct({
          text: FeedbackText,
          files: optional(
            Schema.Array(Schema.String.annotate({ format: "binary" }))
              .check(Schema.isMaxLength(8))
              .annotate({
                description: "Repeat files for logs, screenshots, repros or other attachments. 4 MiB per request.",
              })
          ),
        }).pipe(
          HttpApiSchema.asMultipartStream({
            maxParts: 9,
            maxTotalSize: ByteSize.mebibytes(4),
            maxFieldSize: ByteSize.kibibytes(32),
            fieldMimeTypes: [],
          })
        ),
      ],
      success: Schema.Struct(id).pipe(createdStatus),
      error: Schema.Literal("TooLarge")
        .pipe(HttpApiSchema.asNoContent({ decode: () => "TooLarge" as const }), HttpApiSchema.status(413))
        .annotate({ description: "Exceeded JSON (32 KiB) or multipart (4 MiB, 8 files) limits" }),
    })
      .annotate(OpenApi.Summary, "Send feedback without a key")
      .middleware(PublicLimit),
    Endpoint.get("list", "/feedback", {
      query: {
        before: optional(
          Schema.NonEmptyString.check(Schema.isMaxLength(64)).annotate({
            description: "Last ID from the previous page.",
          })
        ),
      },
      success: Schema.Array(FeedbackItem),
      error: Forbidden,
    })
      .annotate(OpenApi.Summary, "List up to 50 submissions, newest first (owner only)")
      .middleware(Auth),
    Endpoint.get("download", "/feedback/files/:id", {
      params: { id: Schema.String.check(Schema.isUUID()).annotate({ description: "File ID from the inbox." }) },
      success: Schema.Uint8Array.pipe(HttpApiSchema.asUint8Array()),
      error: Forbidden,
    })
      .annotate(OpenApi.Summary, "Download an attachment (owner only)")
      .middleware(Auth)
  )
  .middleware(Validate);

const System = HttpApiGroup.make("system")
  .annotate(OpenApi.Description, "Public endpoints for discovery and setup.")
  .add(
    Endpoint.get("health", "/health", { success: Schema.Struct({ service: Schema.Literal("olo") }) }).annotate(
      OpenApi.Summary,
      "Check API availability"
    ),
    Endpoint.get("llms", "/llms.txt", { success: Schema.String.pipe(HttpApiSchema.asText()) }).annotate(
      OpenApi.Summary,
      "Find docs and setup links"
    ),
    Endpoint.get("install", "/install", {
      success: Schema.String.pipe(HttpApiSchema.asText({ contentType: "text/x-sh" })),
    }).annotate(OpenApi.Summary, 'Install the CLI and host server with curl -fsSL "$OLO_URL/install" | bash')
  );

export const Api = HttpApi.make("olo")
  .add(Threads, Hosts, Environments, Files, Accounts, OpenAI, Keys)
  .middleware(Validate)
  .middleware(Auth)
  .add(Feedback, Login, System)
  .middleware(Observe)
  .annotate(HttpApi.PayloadParseOptions, { onExcessProperty: "error" })
  .annotate(HttpApi.QueryParseOptions, { onExcessProperty: "error" })
  .annotateMerge(
    OpenApi.annotations({
      title: "Olo",
      servers: [{ url: "/" }],
      transform: (spec) => compact(spec, numbers),
      version: "2.0.0",
      description:
        "Run Codex, Claude Code or Antigravity (agy) with your subscription. Use an Olo bearer key. For hosted sign-in use /auth/code then /auth/verify. POST /threads, then poll /threads/{id}/events. Timestamps are Unix milliseconds.",
    })
  );
