#!/usr/bin/env bun
import { homedir } from "node:os";

import { BunRuntime, BunServices, BunSocket } from "@effect/platform-bun";
import {
  Config,
  ConfigProvider,
  Console,
  Context,
  Effect,
  FileSystem,
  Latch,
  Option,
  Queue,
  Record,
  Redacted,
  Schema,
  Stdio,
  Stream,
} from "effect";
import { Argument, CliConfig, CliError, CliOutput as Output, Command, Flag, GlobalFlag, Prompt } from "effect/cli";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpMethod } from "effect/http";
import { HttpApiClient, OpenApi } from "effect/http-api";
import { ChildProcess } from "effect/process";
import { Socket } from "effect/socket";

import { host as serve } from "../../agent/host.ts";
import { Api, CodexLogin, HarnessName, Msg, NewThread, Reference } from "../../src/api.ts";
import { CliOutput } from "../../src/wire.ts";
import type { CliInput, CliStart } from "../../src/wire.ts";
import { client, connection, http, pages, server } from "../client.ts";

const option = (name: string, description: string, schema: Schema.Codec<string, string> = Schema.NonEmptyString) =>
  Flag.String(name).pipe(Flag.withSchema(schema), Flag.withDescription(description), Flag.optional);
const { fields } = NewThread;
const options = {
  host: option("host", "Reuse a host and its files", Reference),
  cwd: option("cwd", "Working directory on the host", fields.cwd.schema),
  account: option("account", "Named provider login", Reference),
};
const root = Command.make("olo").pipe(
  Command.withDescription("Run native CLIs on disposable cloud machines or manage persistent Olo threads."),
  Command.withSharedFlags({
    ...options,
    tty: Flag.Boolean("tty").pipe(
      Flag.withDescription("Force a terminal, or disable with --no-tty"),
      Flag.withDefault(undefined)
    ),
  })
);

const json = <A, E>(request: (api: Effect.Success<typeof client>) => Effect.Effect<A, E>) =>
  client.pipe(
    Effect.flatMap(request),
    Effect.flatMap((body) => Console.log(JSON.stringify(body)))
  );

const raw = Command.make(
  "api",
  {
    method: Argument.String("method").pipe(Argument.map((s) => s.toUpperCase())),
    path: Argument.String("path"),
    body: Argument.String("json").pipe(Argument.withDefault(undefined)),
  },
  Effect.fn(function* callApi({ method, path, body }) {
    if (!HttpMethod.isHttpMethod(method) || !path.startsWith("/")) {
      yield* Effect.fail("Expected METHOD /path");
      return;
    }
    const stdio = yield* Stdio.Stdio;
    const data = body === "-" ? yield* Stream.mkString(Stream.decodeText(stdio.stdin)) : body;
    const request = HttpClientRequest.make(method)(path);
    const response = yield* (yield* http).execute(
      data === undefined ? request : HttpClientRequest.bodyText(request, data, "application/json")
    );
    if (response.status >= 400) yield* Effect.fail(`${response.status} ${yield* response.text}`);
    yield* Stream.run(response.stream, stdio.stdout());
    if (response.headers["content-type"]?.includes("application/json") === true) yield* Console.log();
  })
).pipe(Command.withDescription("Call any API path. Use - to read JSON from stdin."));

const provider = Argument.Literals("harness", HarnessName.literals).pipe(
  Argument.withDescription(HarnessName.literals.join(", "))
);
const exit = (code: number) =>
  Effect.sync(() => {
    process.exitCode = code;
  });
const configHome = `${homedir()}/.olo`;
const saved = `${configHome}/connection`;
const defaults = ConfigProvider.layerAdd(
  Effect.gen(function* load() {
    const { OLO_URL, OLO_KEY, OLO_PAIR, OLO_INSTALL_URL } = process.env;
    const fs = yield* FileSystem.FileSystem;
    if (OLO_URL === undefined && OLO_KEY === undefined && OLO_PAIR === undefined && (yield* fs.exists(saved))) {
      const [url, key] = (yield* fs.readFileString(saved)).split("\n");
      return ConfigProvider.fromEnvRecord({ OLO_URL: url, OLO_KEY: key });
    }
    return ConfigProvider.fromEnvRecord({ OLO_URL: OLO_INSTALL_URL });
  })
);
const connect = Command.make(
  "connect",
  { service: Argument.Literals("service", ["cloudflare", "e2b"]).pipe(Argument.withDefault(undefined)) },
  Effect.fn(function* connect({ service }) {
    const fs = yield* FileSystem.FileSystem;
    if (service === "e2b") {
      const { origin } = yield* connection;
      const { environments } = yield* client;
      let apiKey = process.env.E2B_API_KEY;
      if (apiKey === undefined) {
        const project = `${homedir()}/.e2b/config.json`;
        if (yield* fs.exists(project)) {
          const read = Schema.decodeUnknownEffect(
            Schema.fromJsonString(
              Schema.Struct({ projectName: Schema.NonEmptyString, projectApiKey: Schema.NonEmptyString })
            )
          );
          const profile = yield* read(yield* fs.readFileString(project)).pipe(Effect.option);
          if (Option.isSome(profile)) {
            const message = `Connect E2B project ${profile.value.projectName} to ${origin}?`;
            if (!(yield* Prompt.Confirm({ message }))) return yield* Console.log("Cancelled");
            apiKey = profile.value.projectApiKey;
          }
        }
        apiKey ??= Redacted.value(yield* Prompt.Hidden({ message: `E2B project key for ${origin}` })).trim();
      }
      const check = yield* HttpClient.get("https://api.e2b.dev/sandboxes", { headers: { "X-API-Key": apiKey } }).pipe(
        Effect.timeout("10 seconds"),
        Effect.mapError(() => "Could not reach E2B")
      );
      if (check.status !== 200) return yield* Effect.fail(`E2B key check failed (HTTP ${check.status})`);
      yield* environments.connect({ params: { provider: service }, payload: { apiKey } });
      if (!(yield* environments.list()).some((e) => e.name === service)) {
        yield* environments.put({ params: { name: service }, payload: { compute: service } });
      }
      return yield* Console.log(`Connected E2B to ${origin}. Run olo host --environment e2b`);
    }
    const setup = service === "cloudflare";
    if (setup) {
      yield* Console.error(
        "Deploy in your account at https://deploy.workers.cloudflare.com/?url=https://github.com/financialvice/olo"
      );
      yield* Console.error("Set OLO_OWNER_KEY to a random secret (openssl rand -hex 32).");
    }
    const provided = setup ? undefined : process.env.OLO_KEY;
    const url = setup ? undefined : process.env.OLO_URL;
    if (provided !== undefined && url === undefined) {
      return yield* Effect.fail("Set OLO_URL with OLO_KEY to save a connection");
    }
    const origin = yield* server(
      url ??
        (yield* Prompt.String({
          message: "Olo Worker URL",
          default: setup ? "" : (process.env.OLO_INSTALL_URL ?? ""),
        })).trim()
    );
    const key = provided ?? Redacted.value(yield* Prompt.Hidden({ message: `Olo key for ${origin}` })).trim();
    const config = ConfigProvider.fromEnvRecord({ OLO_URL: origin, OLO_KEY: key });
    yield* client.pipe(
      Effect.flatMap((api) => api.keys.list()),
      Effect.provide(ConfigProvider.layer(config))
    );
    yield* fs.makeDirectory(configHome, { recursive: true, mode: 0o700 });
    const temp = yield* fs.makeTempFileScoped({ directory: configHome });
    yield* fs.chmod(temp, 0o600);
    yield* fs.writeFileString(temp, `${origin}\n${key}\n`);
    yield* fs.rename(temp, saved);
    return yield* Console.log(`Connected to ${origin}`);
  })
).pipe(Command.withDescription("Save an Olo connection, deploy on Cloudflare or connect an E2B project"));

const credentials = Effect.fnUntraced(function* credentials(harness: HarnessName) {
  const signIn = Effect.fnUntraced(function* signIn(args: Array<string>, env: Record<string, string> = {}) {
    const { PATH, HOME, TERM, LANG, TMPDIR } = process.env;
    const child = yield* ChildProcess.make(harness, args, {
      env: { PATH, HOME, TERM, LANG, TMPDIR, ...env },
      stdin: "inherit",
      stdout: "inherit",
      stderr: "inherit",
    });
    const code = yield* child.exitCode;
    if (code !== 0) yield* Effect.fail(`${harness} sign-in exited with code ${code}`);
  });
  if (harness === "claude") {
    let token = process.env.CLAUDE_CODE_OAUTH_TOKEN;
    if (token === undefined || token === "") {
      yield* signIn(["setup-token"]);
      token = Redacted.value(yield* Prompt.Hidden({ message: "Paste the Claude setup token" }));
    }
    if (!token.trim()) return yield* Effect.fail("Empty Claude setup token");
    return { harness, env: { CLAUDE_CODE_OAUTH_TOKEN: token.trim() } } as const;
  }
  const fs = yield* FileSystem.FileSystem;
  const home = yield* fs.makeTempDirectoryScoped();
  if (harness === "codex") {
    yield* signIn(["-c", 'cli_auth_credentials_store="file"', "login"], { CODEX_HOME: home });
    const auth = yield* fs.readFileString(`${home}/auth.json`);
    return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(CodexLogin))(auth).pipe(
      Effect.mapError(() => "Expected a ChatGPT sign-in")
    );
  }
  yield* signIn(["login", "--no-browser"], { HOME: home, AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true" });
  const path = ".gemini/antigravity-cli/antigravity-oauth-token";
  const file = yield* fs.readFileString(`${home}/${path}`);
  const auth = Schema.Struct({ token: Schema.Struct({ refresh_token: Schema.NonEmptyString }) });
  yield* Schema.decodeUnknownEffect(Schema.fromJsonString(auth))(file).pipe(
    Effect.mapError(() => "Missing Google refresh token")
  );
  return { harness, files: { [path]: file } } as const;
});
const login = Command.make(
  "login",
  { harness: provider },
  Effect.fn(function* signIn({ harness }) {
    const { accounts } = yield* client;
    const name = Option.getOrElse((yield* root).account, () => harness);
    if (harness !== "codex") yield* Console.error(`Verifying ${name} will use one short cloud turn.`);
    const payload = yield* credentials(harness);
    const result = yield* accounts.put({ params: { name }, payload, query: { verify: "true" } });
    yield* Console.log(JSON.stringify(result));
  })
).pipe(Command.withDescription("Sign in with a provider"));

const { stdin, stdout, stderr } = process;
const size = () => ({ cols: stdout.columns || 80, rows: stdout.rows || 24 });
const resizes = Stream.callback<ReturnType<typeof size>>((queue) => {
  const resize = () => {
    Queue.offerUnsafe(queue, size());
  };
  return Effect.acquireRelease(
    Effect.sync(() => stdout.on("resize", resize)),
    () => Effect.sync(() => stdout.off("resize", resize))
  );
});
const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(CliOutput));
const forwardInput = Effect.fn(function* input(tty: boolean, writer: Socket.Writer) {
  const send = (frame: typeof CliInput.Type) => writer.write(JSON.stringify(frame));
  if (tty && stdin.isTTY) {
    const previous = stdin.isRaw;
    yield* Effect.acquireRelease(
      Effect.sync(() => stdin.setRawMode(true)),
      () => Effect.sync(() => stdin.setRawMode(previous))
    );
  }
  const source = !tty && stdin.isTTY ? Stream.empty : (yield* Stdio.Stdio).stdin;
  const pipe = source.pipe(
    Stream.runForEach((chunk) => send({ stdin: Buffer.from(chunk).toString("base64") })),
    Effect.andThen(send({ eof: true })),
    Effect.andThen(Effect.never)
  );
  return yield* tty ? Effect.raceFirst(pipe, Stream.runForEach(resizes, send)) : pipe;
});
const native = Effect.fn("olo.native")(function* runNative(name: HarnessName, args: ReadonlyArray<string>) {
  const { host, account, cwd, tty: force } = yield* root;
  const { origin, headers } = yield* connection;
  const headless =
    name === "codex" ? args.includes("exec") || args.includes("e") : args.includes("-p") || args.includes("--print");
  const tty = force ?? (stdin.isTTY && stdout.isTTY && !headless);
  const url = new URL(
    HttpApiClient.urlBuilder(Api).hosts.cli({ params: { harness: name }, query: Record.getSomes({ host, account }) }),
    origin
  );
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  if (tty && stderr.isTTY && Option.isNone(host)) {
    yield* Console.error(
      "olo: disposable cloud host. Files and session history disappear on exit. Use --host ID to keep them."
    );
  }
  const socket = yield* Socket.makeWebSocket(url.href, { headers });
  const read = yield* Socket.readerString(socket);
  const writer = yield* socket.writer;
  const start: typeof CliStart.Type = { args, cwd: Option.getOrUndefined(cwd), tty: tty ? size() : undefined };
  yield* writer.write(JSON.stringify(start));
  const ready = yield* Latch.make();
  const output = Effect.gen(function* receive() {
    while (true) {
      for (const message of yield* read) {
        const frame = yield* decode(message);
        if ("error" in frame) return yield* Effect.fail(frame.error);
        if ("exit" in frame) return yield* exit(frame.exit);
        if ("stdout" in frame) stdout.write(Buffer.from(frame.stdout, "base64"));
        else if ("stderr" in frame) stderr.write(Buffer.from(frame.stderr, "base64"));
        else yield* ready.open;
      }
    }
  });
  yield* Effect.raceFirst(output, Effect.andThen(ready.await, forwardInput(tty, writer)));
});

const placement = {
  environment: option("environment", "Named cloud environment", Reference),
  path: option("path", "Persistent directory to restore at /work", fields.path.schema),
  idleTimeout: option("idle-timeout", "Time before sleeping, e.g. 5 minutes", fields.idleTimeout.schema),
};
const threadId = Argument.String("id").pipe(Argument.withSchema(Reference));
const scope = {
  prefix: option("prefix", "Thread ID prefix", Reference),
  limit: Flag.Int("limit").pipe(Flag.withDefault(100)),
};
const promptText = Argument.String("text");
const describe = (error: unknown) => {
  const details = typeof error === "object" && error !== null && "error" in error ? error.error : String(error);
  return Socket.isSocketError(error) ? error.reason.message : String(details);
};
const report = (error: unknown) => Console.error(`olo: ${describe(error)}`).pipe(Effect.andThen(exit(1)));

const control = (action: "interrupt" | "end", description: string) =>
  Command.make(
    action,
    { ids: threadId.pipe(Argument.atLeast(1)) },
    Effect.fn(function* run({ ids }) {
      const { threads } = yield* client;
      yield* Effect.forEach(
        new Set(ids),
        (id) =>
          threads[action]({ params: { id } }).pipe(
            Effect.map((result) => ({ id, ...result })),
            Effect.catch((error) => exit(1).pipe(Effect.as({ id, ok: false, error: describe(error) }))),
            Effect.flatMap((r) => Console.log(JSON.stringify(r)))
          ),
        { concurrency: 8, discard: true }
      );
    })
  ).pipe(Command.withDescription(description));
const olo = root.pipe(
  Command.withSubcommands([
    ...HarnessName.literals.map((name) =>
      Command.make(name, { args: Argument.String("args").pipe(Argument.variadic()) }, ({ args }) =>
        native(name, args)
      ).pipe(Command.withDescription(`Run ${name} with all following arguments`))
    ),
    connect,
    login,
    Command.make("serve", {}, () =>
      Config.all({ url: Config.URL("OLO_URL"), pair: Config.Redacted("OLO_PAIR") }).pipe(
        Effect.mapError(() => "Set OLO_URL and OLO_PAIR to run a paired host."),
        Effect.flatMap(({ url, pair }) => serve({ url: url.origin, pair: Redacted.value(pair) }))
      )
    ).pipe(Command.withDescription("Run this machine as a host with OLO_PAIR (allows remote commands)")),
    Command.make("accounts", {}, () => json((api) => api.accounts.list())).pipe(
      Command.withDescription("List accounts and models")
    ),
    Command.make("check", { name: Argument.String("name").pipe(Argument.withSchema(Reference)) }, ({ name }) =>
      json((api) => api.accounts.check({ params: { name } }))
    ).pipe(Command.withDescription("Verify a login with one short cloud turn (uses quota)")),
    Command.make("hosts", {}, () => json((api) => api.hosts.list())).pipe(Command.withDescription("List hosts")),
    Command.make("host", placement, (flags) =>
      json((api) => api.hosts.create({ payload: Record.getSomes(flags) }))
    ).pipe(Command.withDescription("Create a reusable cloud host")),
    Command.make(
      "threads",
      {
        ...scope,
        harness: Flag.Literals("harness", HarnessName.literals).pipe(Flag.optional),
        status: Flag.Literals("status", ["active", "ended", "all"]).pipe(Flag.optional),
        before: option("before", "Last thread ID on the previous page", Reference),
      },
      Effect.fn(function* listThreads({ limit, ...flags }) {
        const { host } = yield* root;
        yield* json((api) => api.threads.list({ query: { limit, ...Record.getSomes({ ...flags, host }) } }));
      })
    ).pipe(Command.withDescription("List threads, newest first. Defaults to active threads.")),
    Command.make(
      "start",
      {
        ...placement,
        id: option("id", "Thread ID for safe retries", Reference),
        harness: provider,
        model: option("model", "Model ID from accounts"),
        effort: option("effort", "Model effort"),
        text: promptText.pipe(Argument.variadic()),
      },
      Effect.fn(function* startThread({ harness, model, effort, text, ...flags }) {
        const { host, cwd, account } = yield* root;
        const input = Option.liftPredicate(text.join(" "), Schema.is(Schema.NonEmptyString));
        yield* json((api) =>
          api.threads.create({
            payload: {
              ...Record.getSomes({ host, cwd, account, input, ...flags }),
              agent: { harness, ...Record.getSomes({ model, effort }) },
            },
          })
        );
      })
    ).pipe(Command.withDescription("Start a persistent thread, optionally with a message")),
    Command.make(
      "send",
      {
        thread: threadId,
        id: option("id", "Message ID for safe retries", Msg.fields.id.schema),
        priority: Flag.Literals("priority", Msg.fields.priority.schema.literals).pipe(Flag.optional),
        text: promptText.pipe(Argument.atLeast(1)),
      },
      ({ thread, text, ...flags }) =>
        json((api) =>
          api.threads.message({ params: { id: thread }, payload: { text: text.join(" "), ...Record.getSomes(flags) } })
        )
    ).pipe(Command.withDescription("Send a message")),
    Command.make(
      "events",
      {
        ...scope,
        id: threadId.pipe(Argument.optional),
        follow: Flag.Boolean("follow").pipe(
          Flag.withAlias("f"),
          Flag.withDefault(false),
          Flag.withDescription("Stream JSON pages until interrupted or the thread ends")
        ),
        q: option("search", "Literal text to find").pipe(Flag.withAlias("q")),
        types: option("types", "Event names or prefixes, e.g. turn.*,thread.error"),
        after: Flag.Int("after").pipe(Flag.withDescription("Cursor from next"), Flag.withDefault(0)),
        wait: Flag.Int("wait").pipe(Flag.withDescription("Seconds to wait for a match"), Flag.withDefault(undefined)),
      },
      Effect.fn(function* events({ id, prefix, limit, q, types, follow, wait, after }) {
        if (Option.isSome(id) && Option.isSome(prefix)) return yield* Effect.fail("Use an ID or --prefix");
        const { threads } = yield* client;
        const query = { after, limit, ...Record.getSomes({ q, types, prefix }), wait: wait ?? (follow ? 25 : 0) };
        if (follow && query.wait <= 0) return yield* Effect.fail("--follow requires a positive wait");
        const stream = pages(threads, query, Option.getOrUndefined(id));
        return yield* (follow ? stream : Stream.take(stream, 1)).pipe(
          Stream.runForEach((page) => Console.log(JSON.stringify(page)))
        );
      })
    ).pipe(Command.withDescription("Watch activity across threads or read one thread’s native events")),
    control("interrupt", "Interrupt turns in one or more threads"),
    control("end", "End one or more threads and release unused managed compute"),
    raw,
  ])
);

const protectNativeArgs = () => {
  const argv = Bun.argv.slice(2);
  let i = 0;
  for (let flag = argv[i]; flag?.startsWith("--") === true; flag = argv[i]) {
    i += Object.hasOwn(options, flag.slice(2)) ? 2 : 1;
  }
  if (Schema.is(HarnessName)(argv[i])) argv.splice(i + 1, 0, "--");
  if (argv[i] === "help") argv[i] = "--help";
  return argv;
};
const version = Context.getUnsafe(Api.annotations, OpenApi.Version);
BunRuntime.runMain(
  Command.runWith(olo, { version })(protectNativeArgs()).pipe(
    Effect.scoped,
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
    Effect.provide(defaults),
    Effect.provide([
      BunServices.layer,
      BunSocket.layerWebSocketConstructor,
      FetchHttpClient.layer,
      Output.layerPresenter({
        present: (event) =>
          event._tag === "InvalidInvocation"
            ? Console.error(Output.defaultFormatter().formatErrors(event.errors))
            : Output.defaultPresenter.present(event),
      }),
      CliConfig.layer({ builtIns: [GlobalFlag.Help, GlobalFlag.Version, GlobalFlag.Completions] }),
    ]),
    Effect.catchIf((error) => !CliError.isCliError(error), report)
  )
);
