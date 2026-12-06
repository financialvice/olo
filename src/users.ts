import { DurableObject } from "cloudflare:workers";

import { sha256 } from "./util.ts";

export type Indexed = "workspace" | "session";

interface KeyInfo {
  id: string;
  name: string | null;
  created: number;
  hash: string;
}

export class User extends DurableObject<Env> {
  kv = this.ctx.storage.kv;

  get keys() {
    return this.kv.get<Array<KeyInfo>>("keys") ?? [];
  }

  async mint(user: string, name?: string) {
    const key = `olo_${crypto.randomUUID()}${crypto.randomUUID()}`.replaceAll("-", "");
    const info = { id: crypto.randomUUID(), name: name ?? null, created: Date.now(), hash: await sha256(key) };
    await this.ctx.exports.Key.getByName(info.hash).bind(user);
    this.kv.put("keys", [...this.keys, info]);
    return { id: info.id, name: info.name, key };
  }

  accounts(add?: string) {
    const names = [
      ...new Set([...(this.kv.get<Array<string>>("accounts") ?? []), ...(add === undefined ? [] : [add])]),
    ];
    this.kv.put("accounts", names.toSorted());
    return names.toSorted();
  }

  index(kind: Indexed, id: string, on = true) {
    if (on) this.kv.put(`${kind}:${id}`, Date.now());
    else this.kv.delete(`${kind}:${id}`);
  }

  indexed(kind: Indexed) {
    const items = [...this.kv.list<number>({ prefix: `${kind}:` })];
    return items
      .map(([k, created]) => ({ id: k.slice(kind.length + 1), created }))
      .toSorted((a, b) => b.created - a.created);
  }

  list() {
    return this.keys.map((k) => ({ id: k.id, name: k.name, created: k.created }));
  }

  async revoke(id: string) {
    const k = this.keys.find((x) => x.id === id);
    if (k) await this.ctx.exports.Key.getByName(k.hash).bind(null);
    this.kv.put(
      "keys",
      this.keys.filter((x) => x.id !== id)
    );
    return { ok: k !== undefined };
  }
}

export class Key extends DurableObject<Env> {
  kv = this.ctx.storage.kv;

  bind(user: string | null) {
    if (user === null) this.kv.delete("user");
    else this.kv.put("user", user);
  }

  user() {
    return this.kv.get<string>("user") ?? null;
  }
}
