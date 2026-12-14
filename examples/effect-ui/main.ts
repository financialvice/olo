import { Effect, Layer, Option, Result, Schema, Stream } from "effect";
import { AsyncResult } from "effect/reactivity";
import { Command, Component, Route, Router, Subscription, UiSchema } from "effect/ui";
import type { View } from "effect/ui";
import { BrowserHost, BrowserRouter, Html } from "effect/ui/html";

import { HarnessName, Kind } from "../../src/api.ts";
import { Accounts, Call, Copy, Event, Keys, Mint, Output, Reload, Threads, Hosts, follow, signedOut } from "./olo.ts";
import type { Action, Account, Agent, Thread, Host } from "./olo.ts";

const AppRoute = Route.union({
  Home: Route.make("/"),
  Keys: Route.make("/keys"),
  NewThread: Route.make("/new", {
    search: { host: Schema.optional(Schema.String), cwd: Schema.optional(Schema.String) },
  }),
  Host: Route.make("/w/:id", { params: { id: Schema.String } }),
  Thread: Route.make("/s/:id", { params: { id: Schema.String } }),
  NotFound: Route.make("/*"),
});
type AppRoute = typeof AppRoute.Type;
const Nav = Router.navigable(AppRoute);
const home = () => Nav.Home.push().pipe(Command.asNoop);

const short = (id: string) => id.slice(0, 6);
const ago = (t: number) => {
  const s = Math.max(0, (Date.now() - t) / 1000);
  if (s < 60) return "now";
  if (s < 3600) return `${Math.floor(s / 60)}m`;
  if (s < 86_400) return `${Math.floor(s / 3600)}h`;
  return `${Math.floor(s / 86_400)}d`;
};
const brief = (v: Schema.Json | undefined) =>
  (Schema.is(Schema.String)(v) ? v : JSON.stringify(v ?? "")).replaceAll(/\s+/gu, " ").slice(0, 160);
const compact = (o: Readonly<Record<string, string>>) =>
  Object.fromEntries(Object.entries(o).filter(([, v]) => v !== ""));
const plural = (n: number, word: string) => `${n} ${word}${n === 1 ? "" : "s"}`;
const hostState = (w: Host) => {
  if (w.kind === "remote") return w.connected ? "connected" : "offline";
  if (w.running) return "running";
  return w.paused ? "paused" : "stopped";
};
const hostName = (w: Host) => (w.kind === "remote" ? (w.hostname ?? short(w.id)) : short(w.id));
const hostLabel = (w: Host) => `${w.kind === "remote" ? "remote" : "cloud"} · ${hostState(w)}`;
const up = (w: Host) => (w.running || w.connected ? "●" : "○");
const list = <A>(r: AsyncResult.AsyncResult<ReadonlyArray<A>, string>) => AsyncResult.getOrElse(r, () => []);
const always = { args: () => ({}) };

const page = <M, T extends View.Children<M>, B extends View.Children<M>>(h: Html.H<M>, top: T, body: B) =>
  h.main.children(h.header.children(top), h.div.class("scroll").children(h.div.class("col").children(body)));
const failed = <M>(h: Html.H<M>, error: string | null) => error !== null && h.p.class("err").children(error);
const link = <M>(h: Html.H<M>, href: string, text: string) => h.a.attr("href", href).children(text);
const button = <M>(h: Html.H<M>, text: string, msg: M, disabled = false) =>
  h.button.disabled(disabled).on("click", msg).children(text);
const call = <A, B>(
  action: Action,
  ok: (r: { readonly id: string }) => A,
  fail: (r: { readonly error: string }) => B
) =>
  Call.make({ action }).pipe(Command.match({ onSuccess: (id) => ok({ id }), onFailure: (error) => fail({ error }) }));
const mint = <A, B>(name: string, ok: (r: { readonly key: string }) => A, fail: (r: { readonly error: string }) => B) =>
  Mint.make({ name }).pipe(Command.match({ onSuccess: (key) => ok({ key }), onFailure: (error) => fail({ error }) }));

const resolve = (account: Account | undefined, cur: Partial<Agent>) => {
  const models = account?.models ?? [];
  const m = models.find((x) => x.id === cur.model) ?? models.find((x) => x.default === true) ?? models[0];
  const efforts = m?.efforts ?? [];
  const effort = efforts.find((e) => e === cur.effort) ?? m?.effort ?? "";
  return { models, model: m?.id ?? "", defaultEffort: m?.effort, efforts, effort };
};
const option = (value: string, label = value) => ({ value, label });
const select = <M>(
  h: Html.H<M>,
  value: string,
  options: ReadonlyArray<{ readonly value: string; readonly label: string }>,
  on: (value: string) => M
) =>
  h.select
    .disabled(options.length < 2)
    .on("change", (e) => on(e.value))
    .children(options.map((o) => h.option.attr("value", o.value).children(o.label)))
    .value(value);
const pickers = <M>(
  h: Html.H<M>,
  account: Account | undefined,
  cur: Partial<Agent>,
  on: (p: { model: string; effort: string }) => M
) => {
  const { models, model, defaultEffort, efforts, effort } = resolve(account, cur);
  const refit = (id: string) => {
    const next = models.find((x) => x.id === id);
    return { model: id, effort: next?.efforts.find((e) => e === effort) ?? next?.effort ?? "" };
  };
  const fallback = [option("", "harness default")];
  const named = models.map((x) => option(x.id, x.default === true ? `${x.name} (default)` : x.name));
  const levels = efforts.map((e) => option(e, e === defaultEffort ? `${e} (default)` : e));
  return {
    model: select(h, model, models.length === 0 ? fallback : named, (id) => on(refit(id))),
    effort: select(h, effort, defaultEffort === undefined ? [...fallback, ...levels] : levels, (e) =>
      on({ model, effort: e })
    ),
  };
};

const HostMsg = UiSchema.TaggedEnum({
  Pause: {},
  Delete: {},
  Deleted: {},
  Connect: {},
  Connected: { key: Schema.String },
  Copy: {},
  Done: {},
  Failed: { error: Schema.String },
});
const HostPage = Html.component({
  name: "HostPage",
  props: Schema.Struct({ id: Schema.String }),
  model: Schema.Struct({ key: Schema.NullOr(Schema.String), error: Schema.NullOr(Schema.String) }),
  message: HostMsg,
  queries: { hosts: { query: Hosts, ...always }, threads: { query: Threads, ...always } },
}).make({
  init: () => ({ key: null, error: null }),
  update: ($, msg) => {
    const { id } = $.props;
    const run = (_tag: "pause" | "destroy", ok: HostMsg) =>
      $.evolve({ error: null }).run(call({ _tag, id }, () => ok, HostMsg.Failed));
    return HostMsg.match(msg, {
      Pause: () => run("pause", HostMsg.Done()),
      Delete: () => run("destroy", HostMsg.Deleted()),
      Deleted: () => $.run(home()),
      Connect: () =>
        $.evolve({ error: null }).run(
          Mint.make({ name: "", host: id }).pipe(
            Command.match({
              onSuccess: (key) => HostMsg.Connected({ key }),
              onFailure: (error) => HostMsg.Failed({ error }),
            })
          )
        ),
      Connected: ({ key }) => $.evolve({ key }),
      Copy: () => $.run(Copy.make({ text: $.model.key ?? "" })),
      Done: () => $.model,
      Failed: ({ error }) => $.evolve({ error }),
    });
  },
  view: (h, { key, error }) => {
    const { id } = h.props;
    const w = list(h.queries.hosts).find((x) => x.id === id);
    if (w === undefined) return page(h, [h.h1.class("mono").children(id)], [h.p.class("muted").children("loading…")]);
    const busy = h.isRunning(Call);
    const offline = w.kind === "remote" && !w.connected;
    return page(
      h,
      [
        h.h1.class("mono").children(`${up(w)} ${id}`),
        w.kind !== "remote" && w.running && button(h, "Pause", HostMsg.Pause(), busy),
        h.details(
          h.summary("Delete"),
          button(
            h,
            w.kind === "remote" ? "Disconnect host and keep files" : "Delete host and its files",
            HostMsg.Delete(),
            busy
          )
        ),
      ],
      [
        failed(h, error),
        h.table(
          h.tbody(
            h.tr(h.td("kind"), h.td(w.kind === "remote" ? "your machine" : "cloud container")),
            h.tr(h.td("status"), h.td(hostState(w))),
            h.tr(h.td("directory"), h.td(w.cwd ?? "—")),
            h.tr(h.td("threads"), h.td(String(list(h.queries.threads).filter((s) => s.host === id).length)))
          )
        ),
        offline && key === null && h.p(button(h, "Create pairing key", HostMsg.Connect(), h.isRunning(Mint))),
        offline &&
          key !== null &&
          h.p(
            "Give this key to the host app on your machine. Pairing allows your Olo account to run commands as you. Creating a new key revokes the previous one."
          ),
        offline &&
          key !== null &&
          h.p
            .class("cmd")
            .children(h.code(h.span.class("secret").children(key)), " ", button(h, "Copy", HostMsg.Copy())),
        offline &&
          key !== null &&
          h.details(
            h.summary("Terminal setup"),
            h.code(`curl -fsSL "$OLO_URL/install" | bash\nOLO_PAIR="$PAIRING_KEY" olo serve`)
          ),
        h.p(link(h, AppRoute.NewThread.href({ search: { host: id } }), "New thread here")),
      ]
    );
  },
});
type HostMsg = typeof HostMsg.Type;

const Form = Schema.Struct({
  harness: HarnessName,
  account: Schema.String,
  model: Schema.String,
  effort: Schema.String,
  host: Schema.String,
  cwd: Schema.String,
  text: Schema.String,
});
type Form = typeof Form.Type;
const NewMsg = UiSchema.TaggedEnum({
  Changed: { form: Form },
  Start: {},
  Started: { id: Schema.String },
  Failed: { error: Schema.String },
});
const accountFor = (accounts: ReadonlyArray<Account>, f: Form) => {
  const mine = accounts.filter((a) => a.harness === f.harness);
  const account = mine.find((a) => a.name === f.account) ?? mine.find((a) => a.name === f.harness) ?? mine[0];
  return { mine, account };
};
const NewThreadPage = Html.component({
  name: "NewThread",
  props: Schema.Struct({ host: Schema.String, cwd: Schema.String }),
  model: Schema.Struct({ form: Form, error: Schema.NullOr(Schema.String) }),
  message: NewMsg,
  queries: { accounts: { query: Accounts, ...always }, hosts: { query: Hosts, ...always } },
}).make({
  init: ($) => ({
    form: { harness: "claude", account: "", model: "", effort: "", host: $.props.host, cwd: $.props.cwd, text: "" },
    error: null,
  }),
  update: {
    Changed: ($, { form }) => $.evolve({ form }),
    Start: ($) => {
      const { form } = $.model;
      const input = form.text.trim();
      if (input === "") return $.model;
      const { account } = accountFor(list($.queries.accounts), form);
      const { model, effort } = resolve(account, form);
      const agent = { harness: form.harness, ...compact({ model, effort }) };
      const body = {
        agent,
        account: account?.name,
        input,
        ...compact({ host: form.host, cwd: form.cwd.trim() }),
      };
      return $.evolve({ error: null }).run(
        call({ _tag: "createThread", payload: body }, NewMsg.Started, NewMsg.Failed)
      );
    },
    Started: ($, { id }) => $.run(Nav.Thread.push({ params: { id } }).pipe(Command.asNoop)),
    Failed: ($, { error }) => $.evolve({ error }),
  },
  view: (h, { form, error }) => {
    const { mine, account } = accountFor(list(h.queries.accounts), form);
    const set = (patch: Partial<Form>) => NewMsg.Changed({ form: { ...form, ...patch } });
    const pick = pickers(h, account, form, (p) => set(p));
    const hosts = list(h.queries.hosts).map((w) => option(w.id, `${hostName(w)} · ${hostLabel(w)}`));
    const reset = { model: "", effort: "" };
    return page(
      h,
      [h.h1("New thread")],
      [
        h.p(
          h.label(
            "harness ",
            select(
              h,
              form.harness,
              ["claude", "codex", "agy"].map((n) => option(n)),
              (harness) => set({ harness: Schema.decodeUnknownSync(HarnessName)(harness), account: "", ...reset })
            )
          ),
          " ",
          h.label(
            "account ",
            select(
              h,
              account?.name ?? "",
              mine.map((a) => option(a.name)),
              (name) => set({ account: name, ...reset })
            )
          ),
          " ",
          h.label("model ", pick.model),
          " ",
          h.label("effort ", pick.effort)
        ),
        h.p(
          h.label(
            "host ",
            select(h, form.host, [option("", "new cloud host"), ...hosts], (host) => set({ host, cwd: "" }))
          )
        ),
        h.p(
          h.label(
            "folder ",
            h.input
              .attrs({ placeholder: "New folder for this thread", size: "32" })
              .value(form.cwd)
              .on("input", ({ value }) => set({ cwd: value }))
          )
        ),
        h.p
          .class("muted")
          .children(
            "Use an absolute path or a folder under the host’s work directory. Threads in the same folder share edits."
          ),
        h.textarea
          .attrs({ rows: "6", placeholder: "What should the agent do? (⌘↵ to start)", autofocus: "" })
          .value(form.text)
          .on("input", ({ value }) => set({ text: value }))
          .on("keydown", ({ key, meta, ctrl }) => (key === "Enter" && (meta || ctrl) ? NewMsg.Start() : undefined), {
            preventDefault: true,
          }),
        h.p(button(h, "Start thread", NewMsg.Start(), h.isRunning(Call))),
        failed(h, error),
      ]
    );
  },
});

const hidden = new Set(["thread.created", "turn.started", "thread.idle"]);
const describe = (message: Schema.Json | undefined) =>
  Option.match(Schema.decodeUnknownOption(Output)(message), {
    onNone: () => brief(message),
    onSome: ({ type, method, message: m, params }) => {
      if (m !== undefined) {
        return m.content
          .map((c) => {
            if (c.type === "text") return c.text ?? "";
            if (c.type === "tool_use") return `${c.name ?? ""} ${brief(c.input)}`;
            if (c.type === "tool_result") return `↳ ${brief(c.content)}`;
            return c.type;
          })
          .join(" ");
      }
      if (params?.item !== undefined) return `${params.item.type} ${brief(params.item.command ?? params.item.text)}`;
      if (params?.update !== undefined) return `${params.update.sessionUpdate} ${brief(params.update.title)}`;
      return type ?? method ?? brief(message);
    },
  });
const stepOf = ({ type, data: d }: Event) => {
  if (type === "agent.output") return describe(d.message);
  if (type === "agent.ready") {
    return `${d.runtime ?? ""} ready${d.resumed ? " (resumed)" : ""} · ${d.startup_ms}ms`;
  }
  if (type === "host.ready") return `host ready · ${d.ms}ms`;
  return `${type} ${brief(d)}`;
};
const secs = (d: { duration_ms: number }) => `${(d.duration_ms / 1000).toFixed(1)}s`;
const markdown = <M>(h: Html.H<M>, text: string) =>
  text
    .split(/```[\w-]*\n?/u)
    .flatMap<View.Content<M> | string>((part, i) =>
      i % 2 === 1
        ? [h.pre.children(part.replace(/\n$/u, ""))]
        : part.split(/`(?<code>[^`\n]+)`/u).map((p, j) => (j % 2 === 1 ? h.code.children(p) : p))
    );
const said = <M>(h: Html.H<M>, { type, data: d }: Event) => {
  if (type === "message") return h.div.class("you").children(d.text ?? "");
  if (type === "thread.error") return h.p.class("err").children(brief(d.message));
  if (type === "thread.ended") return h.p.class("muted").children("thread ended");
  if (type === "agent.updated") {
    return h.p.class("muted").children(`→ ${d.agent?.model ?? ""} ${d.agent?.effort ?? ""}`);
  }
  if (type !== "turn.completed") return null;
  const error = d.error ?? "";
  if (error !== "") return h.p.class("err").children(error);
  const cost = d.cost_usd ?? 0;
  return h.div.children(
    h.div.class("reply").children(markdown(h, d.result ?? "")),
    h.small.class("muted").children(cost > 0 ? `${secs(d)} · $${cost.toFixed(4)}` : secs(d))
  );
};
const transcript = <M>(h: Html.H<M>, events: ReadonlyArray<Event>) => {
  const out: Array<View.Content<M>> = [];
  let steps: Array<string> = [];
  const flush = (note: string) => {
    const lines = steps.map((s) => h.div.attr("title", s).children(s));
    if (steps.length > 0) out.push(h.details(h.summary(plural(steps.length, "step") + note), lines));
    steps = [];
  };
  for (const e of events) {
    const node = said(h, e);
    if (node !== null) {
      flush(e.type === "turn.completed" ? ` · ${secs(e.data)}` : "");
      out.push(node);
    } else if (!hidden.has(e.type)) {
      steps.push(stepOf(e));
    }
  }
  flush("");
  return h.div.children(out);
};
const status = (ended: boolean, running: boolean) => {
  if (ended) return { dot: "–", label: "ended" };
  return running ? { dot: "◐", label: "working…" } : { dot: "○", label: "idle" };
};
const stateOf = (events: ReadonlyArray<Event>) => {
  let agent: Agent | undefined;
  let host = "";
  let cwd = "";
  let account = "";
  let waiting = false;
  let running = false;
  let ended = false;
  let title = "";
  for (const { type, data } of events) {
    if (type === "thread.created" || type === "agent.updated") ({ agent } = data);
    if (type === "thread.created") {
      ({ host, cwd, account } = data);
    }
    if (type === "agent.updated" && data.account !== undefined) ({ account } = data);
    if (type === "host.disconnected") waiting = true;
    if (type === "host.reconnected" || type === "host.ready") waiting = false;
    if (type === "message" || type === "turn.started") running = true;
    if (type === "thread.idle") {
      running = false;
      waiting = false;
    }
    if (type === "thread.ended") ended = true;
    if (type === "message" && title === "") title = data.text ?? "";
  }
  return {
    agent,
    host,
    cwd,
    account,
    ended,
    waiting,
    running: running && !ended,
    title: title === "" ? "untitled" : title,
  };
};

const ThreadMsg = UiSchema.TaggedEnum({
  Received: { events: Schema.Array(Event) },
  Typed: { text: Schema.String },
  Send: {},
  Switch: { model: Schema.String, effort: Schema.String },
  Interrupt: {},
  End: {},
  Done: {},
  Failed: { error: Schema.String },
});
const ThreadPage = Html.component({
  name: "ThreadPage",
  props: Schema.Struct({ id: Schema.String }),
  model: Schema.Struct({ events: Schema.Array(Event), draft: Schema.String, error: Schema.NullOr(Schema.String) }),
  message: ThreadMsg,
  queries: { accounts: { query: Accounts, ...always } },
}).make({
  init: () => ({ events: [], draft: "", error: null }),
  update: ($, msg) => {
    const { id } = $.props;
    const run = (action: Action) => call(action, () => ThreadMsg.Done(), ThreadMsg.Failed);
    const text = $.model.draft.trim();
    return ThreadMsg.match(msg, {
      Received: ({ events }) => $.evolve({ events: (e) => [...e, ...events] }),
      Typed: ({ text: draft }) => $.evolve({ draft }),
      Send: () => (text === "" ? $.model : $.evolve({ draft: "" }).run(run({ _tag: "message", id, text }))),
      Switch: ({ model, effort }) => $.run(run({ _tag: "update", id, payload: compact({ model, effort }) })),
      Interrupt: () => $.run(run({ _tag: "interrupt", id })),
      End: () => $.run(run({ _tag: "end", id })),
      Done: () => $.evolve({ error: null }),
      Failed: ({ error }) => $.evolve({ error }),
    });
  },
  subscriptions: ({ props }) => [
    Subscription.make("events", props.id, (id) =>
      follow(id).pipe(
        Stream.filter((batch) => batch.length > 0),
        Stream.result,
        Stream.map(
          Result.match({
            onSuccess: (events) => ThreadMsg.Received({ events }),
            onFailure: (error) => ThreadMsg.Failed({ error }),
          })
        )
      )
    ),
  ],
  view: (h, m) => {
    const { agent, host, cwd, account: name, ended, waiting, running, title } = stateOf(m.events);
    const account = list(h.queries.accounts).find((a) => a.name === name);
    const pick = pickers(h, account, agent ?? {}, (p) => ThreadMsg.Switch(p));
    return page(
      h,
      [
        h.h1.attr("title", title).children(title),
        h.span(agent?.harness ?? ""),
        h.span.class("muted").children(name),
        !ended && pick.model,
        !ended && pick.effort,
        host !== "" && link(h, AppRoute.Host.href({ params: { id: host } }), short(host)).class("mono"),
        host !== "" && link(h, AppRoute.NewThread.href({ search: { host, cwd } }), "+ same folder").attr("title", cwd),
        h.span.class("muted").children(waiting && !ended ? "waiting for host" : status(ended, running).label),
        !ended && button(h, "Interrupt", ThreadMsg.Interrupt(), !running),
        !ended && h.details(h.summary("End"), button(h, "End thread", ThreadMsg.End())),
      ],
      [h.lazy(transcript, m.events), failed(h, m.error)]
    )
      .class("chat")
      .children(
        h.footer(
          h.textarea
            .attrs({ rows: "2", placeholder: "Message (↵ send, ⇧↵ newline)", autofocus: "" })
            .disabled(ended)
            .value(m.draft)
            .on("input", ({ value }) => ThreadMsg.Typed({ text: value }))
            .on(
              "keydown",
              ({ key, shift, composing }) => (key === "Enter" && !shift && !composing ? ThreadMsg.Send() : undefined),
              { preventDefault: true }
            ),
          button(h, "Send", ThreadMsg.Send(), ended)
        )
      );
  },
});

const KeysMsg = UiSchema.TaggedEnum({
  Named: { name: Schema.String },
  Mint: {},
  Minted: { key: Schema.String },
  Revoke: { id: Schema.String },
  Copy: {},
  Done: {},
  Failed: { error: Schema.String },
});
const KeysPage = Html.component({
  name: "KeysPage",
  model: Schema.Struct({ name: Schema.String, key: Schema.NullOr(Schema.String), error: Schema.NullOr(Schema.String) }),
  message: KeysMsg,
  queries: { keys: { query: Keys, ...always } },
}).make({
  init: () => ({ name: "", key: null, error: null }),
  update: {
    Named: ($, { name }) => $.evolve({ name }),
    Mint: ($) => $.evolve({ error: null }).run(mint($.model.name.trim(), KeysMsg.Minted, KeysMsg.Failed)),
    Minted: ($, { key }) => $.evolve({ key, name: "" }),
    Revoke: ($, { id }) =>
      $.evolve({ error: null }).run(call({ _tag: "revoke", id }, () => KeysMsg.Done(), KeysMsg.Failed)),
    Copy: ($) => $.run(Copy.make({ text: $.model.key ?? "" })),
    Done: ($) => $.model,
    Failed: ($, { error }) => $.evolve({ error }),
  },
  view: (h, { name, key, error }) => {
    const keys = list(h.queries.keys);
    return page(
      h,
      [h.h1("API keys")],
      [
        h.p.class("muted").children("For machines and scripts: send as ", h.code("Authorization: Bearer <key>"), "."),
        h.form.on("submit", KeysMsg.Mint()).children(
          h.input
            .attrs({ placeholder: "name (optional)", size: "30" })
            .value(name)
            .on("input", ({ value }) => KeysMsg.Named({ name: value })),
          " ",
          h.button.attr("type", "submit").disabled(h.isRunning(Mint)).children("New key")
        ),
        key !== null && h.p.class("cmd").children(h.code(key), " ", button(h, "Copy", KeysMsg.Copy())),
        key !== null && h.p.class("muted").children("Copy it now. It won't be shown again."),
        failed(h, error),
        failed(h, Option.getOrNull(AsyncResult.error(h.queries.keys))),
        h.table(
          h.tbody(
            keys.length === 0
              ? h.tr(h.td.class("muted").children("no keys yet"))
              : keys.map((k) =>
                  h.tr
                    .key(k.id)
                    .children(
                      h.td(k.name ?? "untitled"),
                      h.td.class("mono").children(short(k.id)),
                      h.td.class("muted").children(new Date(k.created).toLocaleString()),
                      h.td(button(h, "Revoke", KeysMsg.Revoke({ id: k.id }), h.isRunning(Call)))
                    )
                )
          )
        ),
      ]
    );
  },
});

const focusOf = (route: AppRoute, threads: ReadonlyArray<Thread>) => {
  if (route._tag === "Host") return route.params.id;
  if (route._tag === "NewThread") return route.search.host ?? "";
  if (route._tag !== "Thread") return "";
  const { id } = route.params;
  return threads.find((s) => s.id === id)?.host ?? "";
};
const AppMsg = UiSchema.TaggedEnum({
  Routed: { route: AppRoute },
  Reload: {},
  Create: { kind: Kind },
  Created: { id: Schema.String },
  Failed: { error: Schema.String },
});
const AppProps = Schema.Struct({ route: AppRoute });
const App = Html.component({
  name: "App",
  props: AppProps,
  model: Schema.Struct({ ...AppProps.fields, error: Schema.NullOr(Schema.String) }),
  message: AppMsg,
  queries: { hosts: { query: Hosts, ...always }, threads: { query: Threads, ...always } },
})
  .make({
    init: ($) => ({ ...$.props, error: null }),
    update: {
      Routed: ($, { route }) => $.evolve({ route }),
      Reload: ($) => $.run(Reload.make()),
      Create: ($, { kind }) =>
        $.evolve({ error: null }).run(call({ _tag: "createHost", kind }, AppMsg.Created, AppMsg.Failed)),
      Created: ($, { id }) => $.run(Nav.Host.push({ params: { id } }).pipe(Command.asNoop)),
      Failed: ($, { error }) => $.evolve({ error }),
    },
    subscriptions: ({ model }) => [Router.subscription(AppRoute, model.route, (route) => AppMsg.Routed({ route }))],
    view: (h, { route, error: failure }) => {
      const hosts = list(h.queries.hosts);
      const threads = list(h.queries.threads);
      const focus = focusOf(route, threads);
      const sid = route._tag === "Thread" ? route.params.id : "";
      const mine = threads.filter((s) => route._tag !== "Host" || s.host === focus);
      const error = Option.getOrElse(
        Option.orElse(AsyncResult.error(h.queries.threads), () => AsyncResult.error(h.queries.hosts)),
        () => failure
      );
      if (error === signedOut) {
        const reload = h.a.attr("href", "").on("click", AppMsg.Reload(), { preventDefault: true });
        return page(h, [h.h1("olo")], [h.p(signedOut, " ", reload.children("Check OLO_KEY and reload."))]);
      }
      const welcome = page(
        h,
        [h.h1("olo")],
        [h.p(link(h, AppRoute.NewThread.href(), "Start a new thread"), " or pick one on the left.")]
      );
      const main = AppRoute.match(route, {
        Home: () => welcome,
        NotFound: () => welcome,
        Keys: () => KeysPage(h, { key: "keys" }),
        NewThread: ({ search }) =>
          NewThreadPage(h, {
            key: `new:${search.host ?? ""}:${search.cwd ?? ""}`,
            props: { host: search.host ?? "", cwd: search.cwd ?? "" },
          }),
        Host: ({ params }) => HostPage(h, { key: `w:${params.id}`, props: { id: params.id } }),
        Thread: ({ params }) => ThreadPage(h, { key: `s:${params.id}`, props: { id: params.id } }),
      });
      return h.div
        .class("app")
        .children(
          h.aside(
            h.p(link(h, AppRoute.Home.href(), "olo"), " ", link(h, AppRoute.Keys.href(), "keys")),
            failed(h, error),
            h.h2("Hosts"),
            h.p(
              button(h, "+ cloud", AppMsg.Create({ kind: "container" }), h.isRunning(Call)),
              " ",
              button(h, "+ my machine", AppMsg.Create({ kind: "remote" }), h.isRunning(Call))
            ),
            h.ul(
              hosts.length === 0
                ? h.li.class("muted").children("none yet")
                : hosts.map((w) =>
                    h.li
                      .key(w.id)
                      .children(
                        link(h, AppRoute.Host.href({ params: { id: w.id } }), `${up(w)} ${hostName(w)}`).class(
                          w.id === focus && "on"
                        ),
                        " ",
                        h.small.class("muted").children(hostLabel(w))
                      )
                  )
            ),
            h.h2(
              "Threads ",
              link(h, AppRoute.NewThread.href(route._tag === "Host" ? { search: { host: focus } } : {}), "+ new")
            ),
            h.ul(
              mine.length === 0
                ? h.li.class("muted").children(focus === "" ? "none yet" : "none on this host")
                : mine.map((s) =>
                    h.li
                      .key(s.id)
                      .children(
                        link(
                          h,
                          AppRoute.Thread.href({ params: { id: s.id } }),
                          `${status(s.status === "ended", s.running).dot} ${s.title ?? "untitled"}`
                        ).class(s.id === sid && "on"),
                        " ",
                        h.small.class("muted").children(`${s.agent.harness} ${ago(s.updated ?? 0)}`)
                      )
                  )
            )
          ),
          main
        );
    },
  })
  .pipe(
    Component.provide(Layer.mergeAll(Hosts.layer, Threads.layer, Accounts.layer, Keys.layer, Call.layer, Mint.layer))
  );

BrowserHost.mount(
  App,
  Effect.map(Router.currentRoute(AppRoute), (route) => ({ route })),
  document.body
).pipe(Layer.provide(BrowserRouter.layerHash({ routes: AppRoute })), Layer.launch, Effect.runFork);
