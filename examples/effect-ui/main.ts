import { Effect, Layer, Option, Schema, Stream } from "effect";
import { AsyncResult } from "effect/reactivity";
import { Command, Component, Route, Router, Subscription, UiSchema } from "effect/ui";
import type { View } from "effect/ui";
import { BrowserHost, BrowserRouter, Html } from "effect/ui/html";

import { Accounts, Call, Copy, Event, Output, Save, Sessions, Workspaces, follow, stored } from "./olo.ts";
import type { Account, Agent, Session, Workspace } from "./olo.ts";

const AppRoute = Route.union({
  Home: Route.make("/"),
  Key: Route.make("/key"),
  NewSession: Route.make("/new", { search: { workspace: Schema.optional(Schema.String) } }),
  Workspace: Route.make("/w/:id", { params: { id: Schema.String } }),
  Session: Route.make("/s/:id", { params: { id: Schema.String } }),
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
const wsState = (w: Workspace) => {
  if (w.kind === "remote") return w.connected ? "connected" : "offline";
  if (w.running) return "running";
  return w.paused ? "paused" : "stopped";
};
const wsLabel = (w: Workspace) => `${w.kind === "remote" ? "remote" : "cloud"} · ${wsState(w)}`;
const up = (w: Workspace) => (w.running || w.connected ? "●" : "○");
const list = <A>(r: AsyncResult.AsyncResult<readonly A[], string>) => AsyncResult.getOrElse(r, () => []);
const always = { args: () => ({}) };

const page = <M, T extends View.Children<M>, B extends View.Children<M>>(h: Html.H<M>, top: T, body: B) =>
  h.main.children(h.header.children(top), h.div.class("scroll").children(h.div.class("col").children(body)));
const failed = <M>(h: Html.H<M>, error: string | null) => error !== null && h.p.class("err").children(error);
const link = <M>(h: Html.H<M>, href: string, text: string) => h.a.attr("href", href).children(text);
const button = <M>(h: Html.H<M>, text: string, msg: M, disabled = false) =>
  h.button.disabled(disabled).on("click", msg).children(text);
const call = <A, B>(
  req: { readonly method: string; readonly path: string; readonly body?: Schema.Json },
  ok: (r: { readonly id: string }) => A,
  fail: (r: { readonly error: string }) => B
) => Call.make(req).pipe(Command.match({ onSuccess: (id) => ok({ id }), onFailure: (error) => fail({ error }) }));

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
  options: readonly { readonly value: string; readonly label: string }[],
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

const WorkspaceMsg = UiSchema.TaggedEnum({
  Pause: {},
  Delete: {},
  Deleted: {},
  Copy: {},
  Done: {},
  Failed: { error: Schema.String },
});
const WorkspacePage = Html.component({
  name: "WorkspacePage",
  props: Schema.Struct({ id: Schema.String, api: Schema.String, key: Schema.String }),
  model: Schema.NullOr(Schema.String),
  message: WorkspaceMsg,
  queries: { workspaces: { query: Workspaces, ...always }, sessions: { query: Sessions, ...always } },
}).make({
  init: () => null,
  update: ($, msg) => {
    const { id, api, key } = $.props;
    const run = (method: string, path: string, ok: WorkspaceMsg) =>
      $.set(null).run(call({ method, path: `/workspaces/${id}${path}` }, () => ok, WorkspaceMsg.Failed));
    return WorkspaceMsg.match(msg, {
      Pause: () => run("POST", "/pause", WorkspaceMsg.Done()),
      Delete: () => run("DELETE", "", WorkspaceMsg.Deleted()),
      Deleted: () => $.run(home()),
      Copy: () => $.run(Copy.make({ text: `curl -fsSL ${api}/connect | OLO_KEY=${key} OLO_WORKSPACE=${id} sh` })),
      Done: () => $.model,
      Failed: ({ error }) => error,
    });
  },
  view: (h, error) => {
    const { id, api, key } = h.props;
    const w = list(h.queries.workspaces).find((x) => x.id === id);
    if (w === undefined) return page(h, [h.h1.class("mono").children(id)], [h.p.class("muted").children("loading…")]);
    const busy = h.isRunning(Call);
    const offline = w.kind === "remote" && !w.connected;
    return page(
      h,
      [
        h.h1.class("mono").children(`${up(w)} ${id}`),
        w.kind !== "remote" && w.running && button(h, "Pause", WorkspaceMsg.Pause(), busy),
        h.details(h.summary("Delete"), button(h, "Delete workspace and its files", WorkspaceMsg.Delete(), busy)),
      ],
      [
        failed(h, error),
        h.table(
          h.tbody(
            h.tr(h.td("kind"), h.td(w.kind === "remote" ? "your machine" : "cloud container")),
            h.tr(h.td("status"), h.td(wsState(w))),
            h.tr(h.td("directory"), h.td(w.cwd ?? "—")),
            h.tr(h.td("sessions"), h.td(String(list(h.queries.sessions).filter((s) => s.workspace === id).length)))
          )
        ),
        offline && h.p("Run this on the machine you want to use (this page updates once it connects):"),
        offline &&
          h.p
            .class("cmd")
            .children(
              h.code(
                `curl -fsSL ${api}/connect | OLO_KEY=`,
                h.span.class("secret").children(key),
                ` OLO_WORKSPACE=${id} sh`
              ),
              " ",
              button(h, "Copy", WorkspaceMsg.Copy())
            ),
        h.p(link(h, AppRoute.NewSession.href({ search: { workspace: id } }), "New session here")),
      ]
    );
  },
});
type WorkspaceMsg = typeof WorkspaceMsg.Type;

const Form = Schema.Struct({
  harness: Schema.String,
  account: Schema.String,
  model: Schema.String,
  effort: Schema.String,
  workspace: Schema.String,
  text: Schema.String,
});
type Form = typeof Form.Type;
const NewMsg = UiSchema.TaggedEnum({
  Changed: { form: Form },
  Start: {},
  Started: { id: Schema.String },
  Failed: { error: Schema.String },
});
const accountFor = (accounts: readonly Account[], f: Form) => {
  const mine = accounts.filter((a) => a.harness === null || a.harness === f.harness);
  const account = mine.find((a) => a.name === f.account) ?? mine.find((a) => a.name === f.harness) ?? mine[0];
  return { mine, account };
};
const NewSessionPage = Html.component({
  name: "NewSession",
  props: Schema.Struct({ workspace: Schema.String }),
  model: Schema.Struct({ form: Form, error: Schema.NullOr(Schema.String) }),
  message: NewMsg,
  queries: { accounts: { query: Accounts, ...always }, workspaces: { query: Workspaces, ...always } },
}).make({
  init: ($) => ({
    form: { harness: "claude", account: "", model: "", effort: "", workspace: $.props.workspace, text: "" },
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
      const agent = compact({ harness: form.harness, model, effort });
      const body = { agent, account: account?.name ?? "", input, ...compact({ workspace: form.workspace }) };
      return $.evolve({ error: null }).run(
        call({ method: "POST", path: "/sessions", body }, NewMsg.Started, NewMsg.Failed)
      );
    },
    Started: ($, { id }) => $.run(Nav.Session.push({ params: { id } }).pipe(Command.asNoop)),
    Failed: ($, { error }) => $.evolve({ error }),
  },
  view: (h, { form, error }) => {
    const { mine, account } = accountFor(list(h.queries.accounts), form);
    const set = (patch: Partial<Form>) => NewMsg.Changed({ form: { ...form, ...patch } });
    const pick = pickers(h, account, form, (p) => set(p));
    const workspaces = list(h.queries.workspaces).map((w) => option(w.id, `${short(w.id)} · ${wsLabel(w)}`));
    const reset = { model: "", effort: "" };
    return page(
      h,
      [h.h1("New session")],
      [
        h.p(
          h.label(
            "harness ",
            select(
              h,
              form.harness,
              ["claude", "codex", "agy"].map((n) => option(n)),
              (harness) => set({ harness, account: "", ...reset })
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
            "workspace ",
            select(h, form.workspace, [option("", "new cloud workspace"), ...workspaces], (workspace) =>
              set({ workspace })
            )
          )
        ),
        h.textarea
          .attrs({ rows: "6", placeholder: "What should the agent do? (⌘↵ to start)", autofocus: "" })
          .value(form.text)
          .on("input", ({ value }) => set({ text: value }))
          .on("keydown", ({ key, meta, ctrl }) => (key === "Enter" && (meta || ctrl) ? NewMsg.Start() : undefined), {
            preventDefault: true,
          }),
        h.p(button(h, "Start session", NewMsg.Start(), h.isRunning(Call))),
        failed(h, error),
      ]
    );
  },
});

const hidden = new Set(["session.created", "turn.started", "session.idle"]);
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
  if (type === "hook") return `hook ${d.on ?? ""} ${d.error ?? ""}`;
  if (type === "agent.ready") {
    return `${d.runtime ?? ""} ready${d.resumed === true ? " (resumed)" : ""} · ${d.startup_ms}ms`;
  }
  if (type === "workspace.ready") return `workspace ready · ${d.ms}ms`;
  return `${type} ${brief(d)}`;
};
const secs = (d: Event["data"]) => `${((d.duration_ms ?? 0) / 1000).toFixed(1)}s`;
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
  if (type === "session.error") return h.p.class("err").children(brief(d.message));
  if (type === "session.ended") return h.p.class("muted").children("session ended");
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
const transcript = <M>(h: Html.H<M>, events: readonly Event[]) => {
  const out: View.Content<M>[] = [];
  let steps: string[] = [];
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
const stateOf = (events: readonly Event[], s: Session | undefined) => {
  let agent: Agent | undefined = s?.agent;
  let workspace = s?.workspace ?? "";
  let running = false;
  let ended = s?.status === "ended";
  let title = s?.title ?? "";
  for (const { type, data } of events) {
    agent = data.agent ?? agent;
    workspace = data.workspace ?? workspace;
    if (type === "turn.started") running = true;
    if (type === "turn.completed" || type === "session.idle") running = false;
    if (type === "session.ended") ended = true;
    if (type === "message" && title === "") title = data.text ?? "";
  }
  return { agent, workspace, ended, running: running && !ended, title: title === "" ? "untitled" : title };
};

const SessionMsg = UiSchema.TaggedEnum({
  Received: { events: Schema.Array(Event) },
  Typed: { text: Schema.String },
  Send: {},
  Switch: { model: Schema.String, effort: Schema.String },
  Interrupt: {},
  End: {},
  Done: {},
  Failed: { error: Schema.String },
});
const SessionPage = Html.component({
  name: "SessionPage",
  props: Schema.Struct({ id: Schema.String }),
  model: Schema.Struct({ events: Schema.Array(Event), draft: Schema.String, error: Schema.NullOr(Schema.String) }),
  message: SessionMsg,
  queries: { sessions: { query: Sessions, ...always }, accounts: { query: Accounts, ...always } },
}).make({
  init: () => ({ events: [], draft: "", error: null }),
  update: ($, msg) => {
    const run = (method: string, path: string, body?: Schema.Json) =>
      call({ method, path: `/sessions/${$.props.id}${path}`, body }, () => SessionMsg.Done(), SessionMsg.Failed);
    const text = $.model.draft.trim();
    return SessionMsg.match(msg, {
      Received: ({ events }) => $.evolve({ events: (e) => [...e, ...events] }),
      Typed: ({ text: draft }) => $.evolve({ draft }),
      Send: () => (text === "" ? $.model : $.evolve({ draft: "" }).run(run("POST", "/messages", { text }))),
      Switch: ({ model, effort }) => $.run(run("PATCH", "", compact({ model, effort }))),
      Interrupt: () => $.run(run("POST", "/interrupt", {})),
      End: () => $.run(run("DELETE", "")),
      Done: () => $.evolve({ error: null }),
      Failed: ({ error }) => $.evolve({ error }),
    });
  },
  subscriptions: ({ props }) => [
    Subscription.make("events", props.id, (id) =>
      follow(id).pipe(
        Stream.filter((batch) => batch.length > 0),
        Stream.map((batch) => SessionMsg.Received({ events: batch }))
      )
    ),
  ],
  view: (h, m) => {
    const s = list(h.queries.sessions).find((x) => x.id === h.props.id);
    const { agent, workspace, ended, running, title } = stateOf(m.events, s);
    const account = list(h.queries.accounts).find((a) => a.name === s?.account);
    const pick = pickers(h, account, agent ?? {}, (p) => SessionMsg.Switch(p));
    return page(
      h,
      [
        h.h1.attr("title", title).children(title),
        h.span(agent?.harness ?? ""),
        h.span.class("muted").children(s?.account ?? ""),
        !ended && pick.model,
        !ended && pick.effort,
        workspace !== "" &&
          link(h, AppRoute.Workspace.href({ params: { id: workspace } }), short(workspace)).class("mono"),
        h.span.class("muted").children(status(ended, running).label),
        !ended && button(h, "Interrupt", SessionMsg.Interrupt(), !running),
        !ended && h.details(h.summary("End"), button(h, "End session", SessionMsg.End())),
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
            .on("input", ({ value }) => SessionMsg.Typed({ text: value }))
            .on(
              "keydown",
              ({ key, shift, composing }) => (key === "Enter" && !shift && !composing ? SessionMsg.Send() : undefined),
              { preventDefault: true }
            ),
          button(h, "Send", SessionMsg.Send(), ended)
        )
      );
  },
});

const focusOf = (route: AppRoute, sessions: readonly Session[]) => {
  if (route._tag === "Workspace") return route.params.id;
  if (route._tag === "NewSession") return route.search.workspace ?? "";
  if (route._tag !== "Session") return "";
  const { id } = route.params;
  return sessions.find((s) => s.id === id)?.workspace ?? "";
};
const AppMsg = UiSchema.TaggedEnum({
  Routed: { route: AppRoute },
  Saved: { api: Schema.String, key: Schema.String },
  Create: { kind: Schema.String },
  Created: { id: Schema.String },
  Failed: { error: Schema.String },
});
const AppProps = Schema.Struct({ route: AppRoute, api: Schema.String, key: Schema.String });
const AppModel = Schema.Struct({ ...AppProps.fields, error: Schema.NullOr(Schema.String) });
const ready = ({ model }: { readonly model: typeof AppModel.Type }) =>
  model.api === "" || model.key === "" ? undefined : {};
const App = Html.component({
  name: "App",
  props: AppProps,
  model: AppModel,
  message: AppMsg,
  queries: { workspaces: { query: Workspaces, args: ready }, sessions: { query: Sessions, args: ready } },
})
  .make({
    init: ($) => ({ ...$.props, error: null }),
    update: {
      Routed: ($, { route }) => $.evolve({ route }),
      Saved: ($, saved) => {
        const next = { api: saved.api.trim().replace(/\/+$/u, ""), key: saved.key.trim() };
        return $.evolve(next).run(Save.make(next), home());
      },
      Create: ($, { kind }) =>
        $.evolve({ error: null }).run(
          call({ method: "POST", path: "/workspaces", body: { kind } }, AppMsg.Created, AppMsg.Failed)
        ),
      Created: ($, { id }) => $.run(Nav.Workspace.push({ params: { id } }).pipe(Command.asNoop)),
      Failed: ($, { error }) => $.evolve({ error }),
    },
    subscriptions: ({ model }) => [Router.subscription(AppRoute, model.route, (route) => AppMsg.Routed({ route }))],
    view: (h, { route, api, key, error: failure }) => {
      const workspaces = list(h.queries.workspaces);
      const sessions = list(h.queries.sessions);
      const focus = focusOf(route, sessions);
      const sid = route._tag === "Session" ? route.params.id : "";
      const mine = sessions.filter((s) => focus === "" || s.workspace === focus);
      const error = Option.getOrElse(
        Option.orElse(AsyncResult.error(h.queries.sessions), () => AsyncResult.error(h.queries.workspaces)),
        () => failure
      );
      const field = (name: string, label: string, type: string, placeholder: string, value: string) =>
        h.p(h.label(label, h.input.attrs({ name, type, placeholder, value, required: "", size: "44" })));
      const settings = page(
        h,
        [h.h1("Connect")],
        [
          h.p("Point this client at an olo API. The URL and key stay in this browser."),
          h.form
            .on("submit", ({ fields }) => AppMsg.Saved({ api: fields.api ?? "", key: fields.key ?? "" }))
            .children(
              field("api", "API URL ", "url", "https://olo.example.com", api),
              field("key", "API key ", "password", "olo_…", key),
              h.button.attr("type", "submit").children("Save")
            ),
        ]
      );
      const welcome = page(
        h,
        [h.h1("olo")],
        [h.p(link(h, AppRoute.NewSession.href(), "Start a new session"), " or pick one on the left.")]
      );
      const main =
        api === "" || key === ""
          ? settings
          : AppRoute.match(route, {
              Home: () => welcome,
              NotFound: () => welcome,
              Key: () => settings,
              NewSession: ({ search }) =>
                NewSessionPage(h, {
                  key: `new:${search.workspace ?? ""}`,
                  props: { workspace: search.workspace ?? "" },
                }),
              Workspace: ({ params }) =>
                WorkspacePage(h, { key: `w:${params.id}`, props: { id: params.id, api, key } }),
              Session: ({ params }) => SessionPage(h, { key: `s:${params.id}`, props: { id: params.id } }),
            });
      return h.div
        .class("app")
        .children(
          h.aside(
            h.p(link(h, AppRoute.Home.href(), "olo"), " ", link(h, AppRoute.Key.href(), "settings")),
            failed(h, error),
            h.h2("Workspaces"),
            h.p(
              button(h, "+ cloud", AppMsg.Create({ kind: "container" }), h.isRunning(Call)),
              " ",
              button(h, "+ my machine", AppMsg.Create({ kind: "remote" }), h.isRunning(Call))
            ),
            h.ul(
              workspaces.length === 0
                ? h.li.class("muted").children("none yet")
                : workspaces.map((w) =>
                    h.li
                      .key(w.id)
                      .children(
                        link(h, AppRoute.Workspace.href({ params: { id: w.id } }), `${up(w)} ${short(w.id)}`).class(
                          w.id === focus && "on"
                        ),
                        " ",
                        h.small.class("muted").children(wsLabel(w))
                      )
                  )
            ),
            h.h2(
              "Sessions ",
              link(h, AppRoute.NewSession.href(focus === "" ? {} : { search: { workspace: focus } }), "+ new")
            ),
            h.ul(
              mine.length === 0
                ? h.li.class("muted").children(focus === "" ? "none yet" : "none in this workspace")
                : mine.map((s) =>
                    h.li
                      .key(s.id)
                      .children(
                        link(
                          h,
                          AppRoute.Session.href({ params: { id: s.id } }),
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
  .pipe(Component.provide(Layer.mergeAll(Workspaces.layer, Sessions.layer, Accounts.layer, Call.layer, Save.layer)));

BrowserHost.mount(
  App,
  Effect.map(Router.currentRoute(AppRoute), (route) => ({ route, ...stored() })),
  document.body
).pipe(Layer.provide(BrowserRouter.layerHash({ routes: AppRoute })), Layer.launch, Effect.runFork);
