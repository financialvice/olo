#!/usr/bin/env bun
import { homedir, hostname } from "node:os";

import { DEFAULT_REGION } from "@distilled.cloud/archil/Credentials";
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
import { FetchHttpClient, HttpClientRequest, HttpMethod } from "effect/http";
import { HttpApiClient, OpenApi } from "effect/http-api";
import { ChildProcess } from "effect/process";
import { Socket } from "effect/socket";

import { host as serve } from "../../agent/host.ts";
import { install } from "../../agent/install.ts";
import { Api, CodexLogin, HarnessName, Code, Email, Msg, NewThread, Reference, Unauthorized } from "../../src/api.ts";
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
    if (OLO_KEY === undefined && OLO_PAIR === undefined && (yield* fs.exists(saved))) {
      const [url, key] = (yield* fs.readFileString(saved)).split("\n");
      if (OLO_URL === undefined || OLO_URL === url) return ConfigProvider.fromEnvRecord({ OLO_URL: url, OLO_KEY: key });
    }
    return ConfigProvider.fromEnvRecord({ OLO_URL: OLO_INSTALL_URL });
  })
);
const project = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      projectName: Schema.NonEmptyString,
      projectApiKey: Schema.NonEmptyString,
    })
  )
);
const profiles = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      currentProfile: Schema.optional(Schema.String),
      profiles: Schema.Record(Schema.String, Schema.Struct({ region: Schema.NonEmptyString })),
    })
  )
);
const signIn = Effect.fnUntraced(function* signIn(
  name: string,
  cmd: string,
  args: Array<string>,
  extra: Record<string, string | undefined> = {}
) {
  const { PATH, HOME, TERM, LANG, TMPDIR } = process.env;
  const child = yield* ChildProcess.make(cmd, args, {
    cwd: homedir(),
    env: { PATH, HOME, TERM, LANG, TMPDIR, ...extra },
    stdin: "inherit",
    stdout: "inherit",
    stderr: "inherit",
  });
  const code = yield* child.exitCode;
  if (code !== 0) yield* Effect.fail(`${name} sign-in exited with code ${code}`);
});
const browserLogin = Effect.fnUntraced(function* browserLogin(service: "archil" | "e2b") {
  const e2b = service === "e2b";
  const installed = Bun.which(service);
  const pkg = e2b ? "@e2b/cli@2.23.0" : "archil@0.2.7";
  const message = `Sign in with ${e2b ? "E2B" : "Archil"} in your browser${installed === null ? ` using ${pkg}` : ""}?`;
  if (!(yield* Prompt.Confirm({ message }))) return;
  const args = installed === null ? ["x", "--bun", "--yes", "--package", pkg, service] : [];
  const { ARCHIL_DISK_CONFIG_DIR, ARCHIL_PROFILE, ARCHIL_REGION, XDG_CONFIG_HOME } = process.env;
  yield* signIn(service, installed ?? process.execPath, [...args, ...(e2b ? ["auth", "login"] : ["login"])], {
    ARCHIL_DISK_CONFIG_DIR,
    ARCHIL_PROFILE,
    ARCHIL_REGION,
    XDG_CONFIG_HOME,
  });
});
const archilHome =
  process.env.ARCHIL_DISK_CONFIG_DIR ??
  (process.platform === "darwin"
    ? `${homedir()}/Library/Application Support/Archil/disk`
    : `${process.env.XDG_CONFIG_HOME ?? `${homedir()}/.config`}/archil/disk`);
const providerLogin = Effect.fnUntraced(function* providerLogin(service: "e2b" | "archil", origin: string) {
  const e2b = service === "e2b";
  const { ARCHIL_REGION, ARCHIL_PROFILE, ARCHIL_API_KEY, E2B_API_KEY } = process.env;
  const supplied = e2b ? E2B_API_KEY : ARCHIL_API_KEY;
  if (supplied !== undefined) return { apiKey: supplied, region: e2b ? undefined : ARCHIL_REGION };
  const fs = yield* FileSystem.FileSystem;
  const file = `${e2b ? `${homedir()}/.e2b` : archilHome}/config.json`;
  if (!(yield* fs.exists(file))) yield* browserLogin(service);
  const text = yield* fs.readFileString(file).pipe(Effect.orElseSucceed(() => ""));
  if (e2b) {
    const profile = Option.getOrUndefined(project(text));
    if (profile) {
      const message = `Connect E2B project ${profile.projectName} to ${origin}? This shares its project key.`;
      if (!(yield* Prompt.Confirm({ message }))) return false;
      return { apiKey: profile.projectApiKey, region: undefined };
    }
  } else {
    const config = Option.getOrUndefined(profiles(text));
    const id = ARCHIL_PROFILE ?? config?.currentProfile;
    if (id !== undefined && config?.profiles[id]) {
      const region = ARCHIL_REGION ?? config.profiles[id].region;
      const message = `Connect Archil profile ${id} (${region}) to ${origin}? This shares its API key.`;
      if (!(yield* Prompt.Confirm({ message }))) return false;
      const path = `${archilHome}/credentials/${encodeURIComponent(id)}.key`;
      if ((yield* fs.stat(path)).mode % 0o100 !== 0) return yield* Effect.fail("Archil key file must be private");
      return { apiKey: (yield* fs.readFileString(path)).trim(), region };
    }
  }
  const message = `${e2b ? "E2B project" : "Archil API"} key for ${origin}`;
  const apiKey = Redacted.value(yield* Prompt.Hidden({ message })).trim();
  const region = e2b
    ? undefined
    : (ARCHIL_REGION ?? (yield* Prompt.String({ message: "Archil region", default: DEFAULT_REGION })));
  return { apiKey, region };
});
const save = Effect.fnUntraced(function* save(origin: string, key: string, id = "") {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(configHome, { recursive: true, mode: 0o700 });
  const temp = yield* fs.makeTempFileScoped({ directory: configHome });
  yield* fs.chmod(temp, 0o600);
  yield* fs.writeFileString(temp, `${origin}\n${key}\n${id}\n`);
  yield* fs.rename(temp, saved);
  return yield* Console.log(`Connected to ${origin}`);
});
const attach = Effect.fnUntraced(function* attach(
  origin: string,
  target: string,
  worker: Effect.Success<typeof client>
) {
  if (origin === target) return yield* Effect.fail("Connect a separate private Olo Worker.");
  const message = `Let ${target} use Containers and R2 on ${origin}?`;
  if (!(yield* Prompt.Confirm({ message }))) return yield* Console.log("Cancelled");
  const { environments } = yield* client;
  const grant = yield* worker.keys.mint({ payload: { name: `Olo · ${target}`, scope: "cloudflare" } });
  yield* environments
    .connect({ params: { provider: "cloudflare" }, payload: { url: origin, apiKey: grant.key } })
    .pipe(Effect.onError(() => worker.keys.revoke({ params: { id: grant.id } }).pipe(Effect.ignore)));
  return yield* Console.log(`Connected Cloudflare to ${target}. Revoke key ${grant.id} on ${origin} to stop access.`);
});
const connect = Command.make(
  "connect",
  { service: Argument.Literals("service", ["cloudflare", "archil", "e2b"]).pipe(Argument.withDefault(undefined)) },
  Effect.fn(function* connect({ service }) {
    if (service === "e2b" || service === "archil") {
      const { origin } = yield* connection;
      const { environments } = yield* client;
      const profile = yield* providerLogin(service, origin);
      if (profile === false) return yield* Console.log("Cancelled");
      const payload = profile.region === undefined ? { apiKey: profile.apiKey } : profile;
      yield* environments.connect({ params: { provider: service }, payload });
      const ready = (yield* environments.providers()).includes("cloudflare");
      const next = ready ? `Run olo host --environment ${service}` : "Run olo connect cloudflare for storage.";
      return yield* Console.log(`Connected ${service === "archil" ? "Archil" : "E2B"} to ${origin}. ${next}`);
    }
    const setup = service === "cloudflare";
    if (setup) {
      yield* Console.error(
        "Deploy in your account at https://deploy.workers.cloudflare.com/?url=https://github.com/financialvice/olo"
      );
      yield* Console.error("Set OLO_OWNER_KEY to a random password (openssl rand -hex 32). Keep it for the next step.");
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
    if (provided === undefined) {
      yield* Console.error(
        "Use the OLO_OWNER_KEY you set at deployment or an app key from POST /keys. Both give full account access."
      );
    }
    const key = provided ?? Redacted.value(yield* Prompt.Hidden({ message: `Olo key for ${origin}` })).trim();
    const config = ConfigProvider.fromEnvRecord({ OLO_URL: origin, OLO_KEY: key });
    const worker = yield* client.pipe(Effect.provide(ConfigProvider.layer(config)));
    yield* worker.keys.list();
    if (setup) {
      const target = yield* Effect.option(connection);
      if (Option.isSome(target)) return yield* attach(origin, target.value.origin, worker);
    }
    return yield* save(origin, key);
  })
).pipe(
  Command.withDescription("Connect to Olo, deploy on Cloudflare, or link Archil or E2B"),
  Command.withExamples([
    {
      command: "olo connect",
      description: "Save a server URL and key. Scripts can set OLO_URL and OLO_KEY.",
    },
    {
      command: "olo connect cloudflare",
      description: "Link Containers and R2 to your signed-in account, or deploy a private server.",
    },
    { command: "olo connect e2b", description: "Link E2B to your Olo account." },
    { command: "olo connect archil", description: "Link Archil to your Olo account." },
  ])
);

const credentials = Effect.fnUntraced(function* credentials(harness: HarnessName) {
  const run = Effect.fnUntraced(function* run(args: Array<string>, env?: Record<string, string>) {
    const native = Bun.which(harness);
    if (native === null) yield* Console.error(`Using Olo's copy of ${harness}. The first run downloads it.`);
    const path = native ?? `${yield* install(harness)}/${harness}`;
    yield* signIn(harness, path, args, env);
  });
  if (harness === "claude") {
    let token = process.env.CLAUDE_CODE_OAUTH_TOKEN;
    if (token === undefined || token === "") {
      yield* run(["setup-token"]);
      token = Redacted.value(yield* Prompt.Hidden({ message: "Paste the Claude setup token" }));
    }
    if (!token.trim()) return yield* Effect.fail("Empty Claude setup token");
    return { harness, env: { CLAUDE_CODE_OAUTH_TOKEN: token.trim() } } as const;
  }
  const fs = yield* FileSystem.FileSystem;
  const home = yield* fs.makeTempDirectoryScoped();
  if (harness === "codex") {
    yield* run(["-c", 'cli_auth_credentials_store="file"', "login"], { CODEX_HOME: home });
    const auth = yield* fs.readFileString(`${home}/auth.json`);
    return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(CodexLogin))(auth).pipe(
      Effect.mapError(() => "Expected a ChatGPT sign-in")
    );
  }
  yield* run(["login", "--no-browser"], { HOME: home, AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true" });
  const path = ".gemini/antigravity-cli/antigravity-oauth-token";
  const file = yield* fs.readFileString(`${home}/${path}`);
  const auth = Schema.Struct({ token: Schema.Struct({ refresh_token: Schema.NonEmptyString }) });
  yield* Schema.decodeUnknownEffect(Schema.fromJsonString(auth))(file).pipe(
    Effect.mapError(() => "Missing Google refresh token")
  );
  return { harness, files: { [path]: file } } as const;
});
const validate = (schema: Schema.Codec<string>, message: string) => (input: string) => {
  const value = input.trim();
  return Schema.is(schema)(value) ? Effect.succeed(value) : Effect.fail(message);
};
const emailLogin = Effect.fnUntraced(function* emailLogin() {
  if (process.env.OLO_KEY !== undefined || process.env.OLO_PAIR !== undefined) {
    return yield* Effect.fail("Unset OLO_KEY and OLO_PAIR before email sign-in. They override saved connections.");
  }
  const baseUrl = yield* server(
    process.env.OLO_URL ?? process.env.OLO_INSTALL_URL ?? "https://olo.clad-health.workers.dev"
  );
  const { auth } = yield* HttpApiClient.make(Api, { baseUrl });
  const email = yield* Prompt.String({
    message: `Email for ${baseUrl}`,
    validate: validate(Email, "Enter a valid email address"),
  });
  const { id } = yield* auth.code({ payload: { email } });
  const name = `CLI on ${hostname()}`.slice(0, 80);
  const verify = Effect.gen(function* verify() {
    const code = Redacted.value(
      yield* Prompt.Hidden({ message: `Code sent to ${email}`, validate: validate(Code, "Enter six digits") })
    );
    return yield* auth.verify({ payload: { id, code, name } });
  });
  const device = yield* verify.pipe(
    Effect.retry({
      times: 4,
      while: (error) =>
        Schema.is(Unauthorized)(error) ? Console.error(error.error).pipe(Effect.as(true)) : Effect.succeed(false),
    })
  );
  return yield* save(baseUrl, device.key, device.id);
});
const logout = Command.make(
  "logout",
  {},
  Effect.fn(function* logout() {
    if (process.env.OLO_KEY !== undefined) yield* Console.error("OLO_KEY stays active until you unset it.");
    const fs = yield* FileSystem.FileSystem;
    if (!(yield* fs.exists(saved))) return yield* Console.log("No saved connection.");
    const [url, key, id] = (yield* fs.readFileString(saved)).split("\n");
    const signedIn = id !== undefined && id.length > 0;
    if (signedIn) {
      yield* client.pipe(
        Effect.flatMap(({ keys }) => keys.revoke({ params: { id } })),
        Effect.provide(ConfigProvider.layer(ConfigProvider.fromEnvRecord({ OLO_URL: url, OLO_KEY: key }))),
        Effect.catchTag("Unauthorized", () => Effect.void)
      );
    }
    yield* fs.remove(saved);
    return yield* Console.log(
      signedIn ? `Signed out of ${url}` : "Forgot the saved connection. The supplied key is still valid."
    );
  })
).pipe(Command.withDescription("Forget the saved connection and revoke this device’s email sign-in"));
const login = Command.make(
  "login",
  { harness: provider.pipe(Argument.withDefault(undefined)) },
  Effect.fn(function* loginAccount({ harness }) {
    if (harness === undefined) return yield* emailLogin();
    if (Option.isNone(yield* Effect.option(connection))) yield* emailLogin();
    const [{ accounts, environments }, { origin }] = yield* Effect.all([client, connection]).pipe(
      Effect.provide(defaults, { local: true })
    );
    const name = Option.getOrElse((yield* root).account, () => harness);
    const providers = yield* environments.providers();
    const verify = harness !== "codex" && providers.includes("cloudflare");
    yield* Console.error(`This saves the ${name} login on ${origin}.`);
    if (verify) yield* Console.error(`Verifying ${name} will use one short cloud turn.`);
    const payload = yield* credentials(harness);
    const result = yield* accounts.put({ params: { name }, payload, query: verify ? { verify: "true" } : {} });
    return yield* Console.log(JSON.stringify(result));
  })
).pipe(Command.withDescription("Sign in to Olo by email, or add a native agent login"));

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
  const read = yield* Socket.readerString(socket).pipe(
    Effect.catchIf(
      (error) => error.reason._tag === "SocketOpenError",
      Effect.fnUntraced(function* setup() {
        const { accounts, hosts, environments } = yield* client;
        const id = Option.getOrElse(account, () => name);
        const linked = yield* accounts
          .get({ params: { name: id } })
          .pipe(
            Effect.catchTag("Missing", () =>
              Effect.fail(`Run olo ${id === name ? "" : `--account ${id} `}login ${name} first.`)
            )
          );
        if (linked.harness !== name) return yield* Effect.fail(`Account ${id} is for ${linked.harness}.`);
        if (Option.isSome(host)) yield* hosts.get({ params: { id: host.value } });
        else if (!(yield* environments.providers()).includes("cloudflare")) {
          return yield* Effect.fail("Run olo connect cloudflare or use --host with a paired machine.");
        }
        return yield* Effect.fail(`Could not open a WebSocket to ${origin}.`);
      })
    )
  );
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
  if (Schema.is(Unauthorized)(error) && error.error === "unauthorized") {
    return "Invalid Olo key. Run olo login or olo connect.";
  }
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
const serveHost = Effect.fnUntraced(function* serveHost() {
  const pair = process.env.OLO_PAIR;
  if (pair !== undefined) return yield* serve({ url: (yield* Config.URL("OLO_URL")).origin, pair });
  const { origin } = yield* connection;
  const { hosts } = yield* client;
  const { host } = yield* root;
  const message = `Allow your Olo account at ${origin} to run commands as you on this machine?`;
  if (!(yield* Prompt.Confirm({ message, initial: false }))) return yield* Console.log("Cancelled");
  const id = Option.isSome(host) ? host.value : (yield* hosts.create({ payload: { kind: "remote" } })).id;
  const { key } = yield* hosts.pair({ params: { id } });
  yield* Console.error(`Host ${id}. Reconnect with olo --host ${id} serve`);
  return yield* serve({ url: origin, pair: key });
});
const olo = root.pipe(
  Command.withSubcommands([
    ...HarnessName.literals.map((name) =>
      Command.make(name, { args: Argument.String("args").pipe(Argument.variadic()) }, ({ args }) =>
        native(name, args)
      ).pipe(Command.withDescription(`Run ${name} with all following arguments`))
    ),
    connect,
    login,
    logout,
    Command.make("serve", {}, serveHost).pipe(
      Command.withDescription("Pair this machine or use OLO_PAIR to run a host server")
    ),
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
