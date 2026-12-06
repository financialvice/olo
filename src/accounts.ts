import { DurableObject } from "cloudflare:workers";

import type { Cred, HarnessName, Model } from "./api.ts";
import { refresh } from "./codex.ts";
import { scoped } from "./util.ts";

export class Account extends DurableObject<Env> {
  kv = this.ctx.storage.kv;

  get account() {
    const a = this.kv.get<Cred>("account");
    if (!a) throw new Error("account not found");
    return a;
  }

  put(a: Cred, user: string, name: string) {
    this.kv.put("account", a);
    this.kv.delete("models");
    if (a.harness !== undefined) this.ctx.waitUntil(this.probe(user, name, a.harness));
    return this.info();
  }

  info() {
    const a = this.account;
    const models = this.kv.get<Array<Model>>("models") ?? [];
    return { harness: a.harness ?? null, models, env: Object.keys(a.env ?? {}), files: Object.keys(a.files ?? {}) };
  }

  models(models: Array<Model>) {
    this.kv.put("models", models);
  }

  async probe(user: string, account: string, harness: HarnessName) {
    const id = crypto.randomUUID();
    const sid = crypto.randomUUID();
    const w = this.ctx.exports.Workspace.getByName(scoped(user, id));
    const s = this.ctx.exports.Session.getByName(scoped(user, sid));
    await w.init(id, scoped(user, id), "container");
    try {
      await s.create(sid, { agent: { harness }, account, workspace: id, origin: "", user });
      await s.events(0, ["agent.ready", "session.error"], 55_000);
    } finally {
      await s.end();
      await w.destroy();
    }
  }

  async credential() {
    const a = this.account;
    if (a.refresh !== "codex") return a;
    const r = await refresh(a);
    if (r.stored !== a) this.kv.put("account", r.stored);
    return r.cred;
  }
}
