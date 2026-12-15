import { DurableObject } from "cloudflare:workers";
import { Effect, Request, RequestResolver, Schema } from "effect";

import { indexThread, listThreads } from "../reylo/dist/queries.ts";
import { Conflict, DEFAULT_IDLE, Invalid, Missing, ThreadSummary } from "./api.ts";
import type {
  Environment,
  EventQuery,
  FeedbackItem,
  Host,
  ListThreads,
  Provider,
  ProviderKey,
  RecordedEvent,
} from "./api.ts";
import { cloudflare, connectFirst } from "./cloud/cloudflare.ts";
import { Journal } from "./events.ts";
import { sha256 } from "./util.ts";

export interface Attachment {
  name: string;
  type: string;
  data: Uint8Array;
}

export interface Entry {
  path: string;
  bytes?: number;
  mode: number;
  link?: string;
  hash?: string;
  blob?: string;
  offset?: number;
}

const entryKey = (id: string, root: string, path: string) =>
  path.startsWith("work/") ? `fs:${root}/${path.slice(5)}` : `sessions:${id}/${path.slice(6)}`;
const overlap = (a: string, b: string) => a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
const parseThread = Schema.decodeUnknownSync(Schema.fromJsonString(ThreadSummary));

interface KeyInfo {
  id: string;
  name: string | null;
  created: number;
  hash: string;
  scope?: "cloudflare";
}

type Events = ReadonlyArray<typeof RecordedEvent.Type>;
class Publication extends Request.Class<{ summary: ThreadSummary; events: Events }, void> {}

export class User extends DurableObject {
  kv = this.ctx.storage.kv;
  journal = new Journal(this.ctx.storage);

  environments() {
    return [...this.kv.list<Environment>({ prefix: "env:" })].map(([k, v]) => ({ name: k.slice(4), ...v }));
  }

  setEnvironment(name: string, settings: Environment | null) {
    if (settings?.mount && settings.compute !== "archil") throw new Invalid({ error: "Mounts require Archil compute" });
    const key = `env:${name}`;
    if (settings === null) this.kv.delete(key);
    else this.kv.put(key, settings);
    return { name, ...settings };
  }

  resolveEnvironment(environment: string) {
    const settings = this.kv.get<Environment>(`env:${environment}`);
    if (!settings) throw new Missing({ error: "environment not found" });
    const { compute = "cloudflare", image, idleTimeout = DEFAULT_IDLE } = settings;
    if (compute === "cloudflare" && image !== undefined && this.owner && !this.env.IMAGES.split(",").includes(image)) {
      throw new Invalid({ error: "Unknown Cloudflare image binding" });
    }
    if (compute !== "cloudflare" && this.provider(compute) === undefined) {
      throw new Invalid({ error: "Connect the compute provider first" });
    }
    return { ...settings, compute, environment, idleTimeout };
  }

  get owner() {
    return this.ctx.id.equals(this.ctx.exports.User.idFromName(this.env.OWNER));
  }
  providers() {
    const names: Array<Provider> = ["cloudflare", "archil", "e2b", "daytona"];
    return names.filter((name) => (name === "cloudflare" && this.owner) || this.provider(name) !== undefined);
  }
  provider(name: string) {
    const value = this.kv.get<ProviderKey | string>(`provider:${name}`);
    return typeof value === "string" ? { apiKey: value } : value;
  }

  setProvider(name: Provider, key: ProviderKey | null) {
    if (name === "cloudflare" && this.owner) {
      throw new Conflict({ error: "This account already owns the deployment’s Cloudflare resources." });
    }
    const renewing = key?.url !== undefined && key.url === this.kv.get("storage");
    if (
      !renewing &&
      [...this.kv.list<string>({ prefix: "using:" })].some(([, v]) => name === "cloudflare" || v === name)
    ) {
      throw new Conflict({ error: "provider in use" });
    }
    const field = `provider:${name}`;
    if (key === null) return this.kv.delete(field);
    if (key.url !== undefined && !renewing) this.useStorage(key.url);
    if (name === "archil" || name === "e2b") {
      const env = this.kv.get<Environment>(`env:${name}`);
      if (env && env.compute !== name) {
        throw new Conflict({ error: `Environment ${name} already uses another provider` });
      }
      if (!env) this.setEnvironment(name, { compute: name });
    }
    this.kv.put(field, key);
    return true;
  }

  private useStorage(url: string) {
    if (["fs:", "sessions:"].some((prefix) => [...this.kv.list({ prefix, limit: 1 })].length > 0)) {
      throw new Conflict({ error: "Reconnect the Worker that holds your files." });
    }
    this.kv.put("storage", url);
  }

  mount(id: string, path: string, compute: string) {
    if (!this.owner && this.provider("cloudflare") === undefined) throw connectFirst();
    if (compute !== "cloudflare" && this.provider(compute) === undefined) {
      throw new Missing({ error: "provider key not found" });
    }
    this.writable(path, id);
    const current = this.kv.get<Entry>(`fs:${path}`);
    if (current?.blob !== undefined || current?.link !== undefined) throw new Conflict({ error: "path conflict" });
    this.kv.put(`mount:${id}`, path);
    this.kv.put(`using:${id}`, compute);
    return this.tree(path, id);
  }

  unmount(info: typeof Host.Type, permanent = false) {
    const { id } = info;
    if (permanent) {
      this.clear(`sessions:${id}`, true);
      this.removeHost(id);
    } else this.index(info);
    this.kv.delete(`mount:${id}`);
    this.kv.delete(`using:${id}`);
  }

  writable(path: string, id?: string) {
    for (const [k, v] of this.kv.list<string>({ prefix: "mount:" })) {
      if (k !== `mount:${id}` && overlap(path, v)) throw new Conflict({ error: "path in use" });
    }
    const parts = path.split("/");
    for (let i = 1; i < parts.length; i++) {
      const parent = this.kv.get<Entry>(`fs:${parts.slice(0, i).join("/")}`);
      if (parent?.blob !== undefined || parent?.link !== undefined) throw new Conflict({ error: "path conflict" });
    }
  }

  copy(id: string, from: string, to: string) {
    this.writable(from, id);
    this.writable(to);
    if (overlap(from, to)) throw new Conflict({ error: "fork paths overlap" });
    const prefix = `fs:${from}/`;
    this.ctx.storage.transactionSync(() => {
      const blobs: Array<string> = [];
      for (const [key, entry] of this.kv.list<Entry>({ prefix })) {
        this.kv.put(`fs:${to}/${key.slice(prefix.length)}`, entry);
        if (entry.blob !== undefined) blobs.push(entry.blob);
      }
      this.collect([], blobs, true);
    });
  }

  tree(path: string, id: string) {
    const entries: Array<Entry> = [];
    for (const [root, prefix] of [
      ["work/", `fs:${path}/`],
      ["homes/", `sessions:${id}/`],
    ] as const) {
      for (const [key, v] of this.kv.list<Entry>({ prefix })) {
        entries.push({ ...v, path: root + key.slice(prefix.length) });
      }
    }
    return entries;
  }

  listFiles(path?: string) {
    return [...this.kv.list<Entry>({ prefix: path === undefined ? "fs:" : `fs:${path}/` })].flatMap(([key, v]) =>
      v.blob === undefined ? [] : [{ path: key.slice(3), bytes: v.bytes ?? 0 }]
    );
  }

  collect(removed: Array<string>, added: Array<string> = [], copied = false) {
    for (const [blob, refs] of Map.groupBy(added, (v) => v)) {
      const key = `refs:${blob}`;
      const count = copied ? (this.kv.get<number>(key) ?? 1) : 0;
      if (copied || refs.length > 1) this.kv.put(key, count + refs.length);
    }
    const garbage: Array<string> = [];
    for (const [blob, refs] of Map.groupBy(removed, (v) => v)) {
      const key = `refs:${blob}`;
      const left = (this.kv.get<number>(key) ?? 1) - refs.length;
      if (left > 0) this.kv.put(key, left);
      else {
        this.kv.delete(key);
        garbage.push(blob);
      }
    }
    this.discard(garbage);
  }
  private discard(garbage: Array<string>) {
    for (let i = 0; i < garbage.length; i += 1000) {
      const target = this.owner ? this.env.FILES : cloudflare(this.provider("cloudflare"));
      this.ctx.waitUntil(target.delete(garbage.slice(i, i + 1000)));
    }
  }
  file(path: string, entry?: Entry, storage?: string) {
    const key = `fs:${path}`;
    const old = this.kv.get<Entry>(key);
    if (entry) {
      if (!this.owner && storage !== this.provider("cloudflare")?.url) {
        throw new Conflict({ error: "Storage changed during upload. Retry the request." });
      }
      this.writable(path);
      if ((old && old.blob === undefined) || [...this.kv.list({ prefix: `${key}/`, limit: 1 })].length) {
        throw new Conflict({ error: "path conflict" });
      }
      this.kv.put(key, entry);
      if (old?.blob !== undefined) this.collect([old.blob]);
    }
    return old;
  }

  confirmUpload(staged: Array<[string, string]>, id?: string) {
    const root = id === undefined ? "" : this.kv.get<string>(`mount:${id}`);
    if (root === undefined) return false;
    const missing = staged.filter(([path, blob]) => {
      const key = id === undefined ? `fs:${path}` : entryKey(id, root, path);
      return this.kv.get<Entry>(key)?.blob !== blob;
    });
    this.discard(missing.flatMap(([, blob]) => (this.kv.get(`refs:${blob}`) === undefined ? [blob] : [])));
    return missing.length === 0;
  }

  remove(path: string, recursive: boolean) {
    this.writable(path);
    return this.clear(`fs:${path}`, recursive);
  }

  private clear(key: string, recursive: boolean) {
    const entries = [...this.kv.list<Entry>({ prefix: `${key}/`, limit: recursive ? undefined : 1 })];
    if (!recursive && entries.length) throw new Conflict({ error: "Directory not empty. Use recursive=true." });
    const file = this.kv.get<Entry>(key);
    if (file) entries.push([key, file]);
    if (entries.some(([, entry]) => entry.blob !== undefined) && !this.owner && !this.provider("cloudflare")) {
      throw connectFirst();
    }
    const garbage: Array<string> = [];
    for (const [k, entry] of entries) {
      this.kv.delete(k);
      if (entry.blob !== undefined) garbage.push(entry.blob);
    }
    this.collect(garbage);
    return { ok: entries.length > 0 };
  }

  commit(id: string, changes: ReadonlyMap<string, Entry | undefined>) {
    const root = this.kv.get<string>(`mount:${id}`);
    if (root === undefined) throw new Conflict({ error: "path lease expired" });
    const garbage: Array<string> = [];
    const added: Array<string> = [];
    this.ctx.storage.transactionSync(() => {
      for (const [p, entry] of changes) {
        const key = entryKey(id, root, p);
        const prev = this.kv.get<Entry>(key)?.blob;
        if (entry?.blob !== undefined && entry.blob !== prev) added.push(entry.blob);
        if (prev !== undefined && prev !== entry?.blob) garbage.push(prev);
        if (entry) this.kv.put(key, entry);
        else this.kv.delete(key);
      }
      this.collect(garbage, added);
    });
  }

  get keys() {
    return this.kv.get<Array<KeyInfo>>("keys") ?? [];
  }

  async mint(user: string, name?: string, scope?: "cloudflare") {
    if (scope && (user !== this.env.OWNER || this.env.MAIL)) {
      throw new Invalid({ error: "Issue Cloudflare keys on a private deployment." });
    }
    const key = `olo_${crypto.randomUUID()}${crypto.randomUUID()}`.replaceAll("-", "");
    const info = { id: crypto.randomUUID(), name: name ?? null, created: Date.now(), hash: await sha256(key), scope };
    await this.ctx.exports.Key.getByName(info.hash).bind(user, scope);
    this.kv.put("keys", [...this.keys, info]);
    return { id: info.id, name: info.name, key };
  }

  submitFeedback(text: string, attachments: Array<Attachment>) {
    const created = Date.now();
    const id = `${created}-${crypto.randomUUID()}`;
    const day = Math.floor(created / 86_400_000);
    const usage = this.kv.get<{ day: number; bytes: number }>("usage");
    const bytes =
      attachments.reduce((sum, file) => sum + file.data.byteLength, new TextEncoder().encode(text).length) +
      (usage?.day === day ? usage.bytes : 0);
    if (bytes > this.env.FEEDBACK_DAILY_BYTES) return null;
    return this.ctx.storage.transactionSync(() => {
      const files = attachments.map(({ name, type, data }) => {
        const file = crypto.randomUUID();
        this.kv.put(`file:${file}`, data);
        return { id: file, name, type, bytes: data.byteLength };
      });
      this.kv.put("usage", { day, bytes });
      this.kv.put(`feedback:${id}`, { id, created, text: text.trim(), files } satisfies FeedbackItem);
      return { id };
    });
  }

  attachment(id: string) {
    return this.kv.get<Uint8Array>(`file:${id}`);
  }

  feedback(before?: string) {
    const end = before === undefined ? undefined : `feedback:${before}`;
    const rows = this.kv.list<FeedbackItem>({ prefix: "feedback:", end, reverse: true, limit: 50 });
    return [...rows].map(([, item]) => item);
  }

  accounts(name?: string, remove = false) {
    const names = this.kv.get<Array<string>>("accounts") ?? [];
    if (name === undefined) return names;
    const next = new Set(names);
    if (remove) next.delete(name);
    else next.add(name);
    if (next.size === names.length) return names;
    const sorted = [...next].toSorted();
    this.kv.put("accounts", sorted);
    return sorted;
  }

  private readonly publications = RequestResolver.fromFunctionBatched<Publication>((entries) =>
    this.ctx.storage.transactionSync(() => entries.map(({ request }) => this.indexActivity(request)))
  ).pipe(RequestResolver.batchN(32));

  private indexActivity({ summary, events }: Publication) {
    const { id, created, status } = summary;
    indexThread.runSync(this.journal.sql, { id, created, status, details: JSON.stringify(summary) });
    for (const { seq, t, type, data } of events) {
      this.journal.append({ key: `${id}:${seq}`, thread: id, source: seq, t, type, data: JSON.stringify(data) });
    }
  }

  async publish(summary: ThreadSummary, events: Events) {
    return await Effect.runPromise(Effect.request(new Publication({ summary, events }), this.publications));
  }

  async activity(query: EventQuery) {
    return await this.journal.poll(query);
  }

  threads({ prefix = "", limit = 100, host, harness, status = "active", before }: ListThreads) {
    return listThreads
      .runSync(this.journal.sql, {
        prefix,
        scope: `${prefix.slice(0, 49)}*`,
        status,
        host: host ?? "",
        hosts: `${host?.slice(0, 49) ?? ""}*`,
        harness: harness ?? "*",
        before: before ?? "",
        size: limit,
      })
      .map((row) => parseThread(row.details));
  }

  removeHost(id: string) {
    this.kv.delete(`host:${id}`);
  }

  index(info: typeof Host.Type) {
    const key = `host:${info.id}`;
    const row = this.kv.get<number | typeof Host.Type>(key);
    const created = typeof row === "number" ? row : (row?.created ?? Date.now());
    this.kv.put(key, { ...info, created });
  }

  hosts() {
    const live = new Set([...this.kv.list({ prefix: "using:" })].map(([k]) => k.slice(6)));
    const items = [...this.kv.list<number | typeof Host.Type>({ prefix: "host:" })];
    return items
      .map(([k, item]) => {
        const id = k.slice(5);
        const created = typeof item === "number" ? item : (item.created ?? 0);
        const saved = typeof item !== "number" && item.kind === "container" && !live.has(id) ? item : undefined;
        return { id, created, saved };
      })
      .toSorted((a, b) => b.created - a.created);
  }

  list() {
    return this.keys.map((k) => ({ id: k.id, name: k.name, created: k.created, ...(k.scope && { scope: k.scope }) }));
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

interface Challenge {
  id: string;
  user: string;
  ip: string;
  hash: string | null;
  time: number;
  remaining: number;
}

export const sessionLifetime = 30 * 86_400_000;
interface Session {
  user: string;
  email: string;
  expires: number;
}
export class Key extends DurableObject {
  kv = this.ctx.storage.kv;

  async signIn(user: string, email: string) {
    const expires = Date.now() + sessionLifetime;
    this.kv.put("session", { user, email, expires } satisfies Session);
    await this.ctx.storage.setAlarm(expires);
  }

  session() {
    const value = this.kv.get<Session>("session");
    return value && value.expires > Date.now() ? value : null;
  }

  async signOut() {
    await this.ctx.storage.deleteAll();
  }

  override async alarm() {
    await this.signOut();
  }

  get challenges() {
    return (this.kv.get<Array<Challenge>>("codes") ?? []).filter((c) => Date.now() - c.time < 86_400_000);
  }

  reserve(id: string, user: string, ip: string, hash: string) {
    const codes = this.challenges;
    const time = Date.now();
    if (codes.length >= 25) return "Daily sign-in email limit reached. Try again later.";
    if (codes.some((c) => c.user === user && c.hash !== null && time - c.time < 60_000)) {
      return "Wait a minute before requesting another code.";
    }
    if (codes.filter((c) => (c.user === user || c.ip === ip) && time - c.time < 3_600_000).length >= 5) {
      return "Too many codes requested. Try again in an hour.";
    }
    this.kv.put("codes", [...codes, { id, user, ip, hash, time, remaining: 5 }]);
    return null;
  }

  consume(id: string, hash: string, user?: string) {
    const codes = this.challenges;
    const c = codes.find((item) => item.id === id);
    if (!c || c.hash === null || c.remaining === 0 || Date.now() - c.time >= 600_000) return null;
    const valid = c.hash === hash && (user === undefined || user === c.user);
    if (valid) c.hash = null;
    else c.remaining -= 1;
    this.kv.put("codes", codes);
    return valid ? c.user : null;
  }

  bind(user: string | null, scope: "user" | "cloudflare" = "user") {
    if (user === null) {
      this.kv.delete("user");
      this.kv.delete("cloudflare");
    } else this.kv.put(scope, user);
  }

  user(scope: "user" | "cloudflare" = "user") {
    return this.kv.get<string>(scope) ?? null;
  }
}
