import { Effect, Latch, Schema } from "effect";

import { migrate } from "../reylo/dist/migrate.js";
import { appendEvent, lastEvent, readEvents } from "../reylo/dist/queries.ts";
import { Invalid, RecordedEvent } from "./api.ts";
import type { Event, EventQuery } from "./api.ts";

const parse = Schema.decodeUnknownSync(RecordedEvent);
const json = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const names = RecordedEvent.members.map((e) => e.fields.type.literal);
const search = (global: boolean, backlog: boolean, prefix: string, types: ReadonlyArray<string>, q: string) => {
  const kind = backlog && types.length === 1 ? (types[0] ?? "") : "";
  const hints = global ? [q, backlog ? prefix : "", /\.\w{2}/u.exec(kind)?.[0] ?? kind] : [];
  const grams = hints.flatMap((hint) =>
    Array.from(hint.matchAll(/(?=(?<gram>.{3}))/gsu), ([, gram = ""]) => `"${gram.replaceAll('"', '""')}"`)
  );
  const unique = [...new Set(grams)];
  const stride = Math.ceil(unique.length / 8);
  const phrase = unique.filter((_, i) => i % stride === 0 || i === unique.length - 1).join(" ");
  const escaped = JSON.stringify(q).slice(1, -1);
  return {
    scan: Number(!phrase),
    phrase: phrase || '""',
    filter: Number(q !== ""),
    term: global ? q : escaped,
    pattern: `%${/^.{0,12}/su.exec(escaped)?.[0] ?? ""}%`,
  };
};
const local = new Set<Event["type"]>(["agent.output", "agent.stdout", "mcp.status"]);
export const activity = new Set(names.filter((type) => !local.has(type)));

export const maxRowBytes = 7_500_000;
const part = maxRowBytes / 3;
type Listener = (thread: string, type: string) => void;

export class Journal {
  readonly sql: SqlStorage;
  private readonly kv: SyncKvStorage;
  private readonly listeners = new Set<Listener>();

  constructor(storage: DurableObjectStorage) {
    migrate(storage);
    this.sql = storage.sql;
    this.kv = storage.kv;
  }

  append(row: appendEvent.Params) {
    const { data } = row;
    const large = data.length > part && new TextEncoder().encode(data).length > maxRowBytes;
    const seq = appendEvent.runSync(this.sql, large ? { ...row, data: "null" } : row)?.seq;
    if (large && seq !== undefined) {
      for (let i = 0; i < data.length; i += part) {
        this.kv.put(`part:${seq}:${String(i).padStart(10, "0")}`, data.slice(i, i + part));
      }
    }
    if (seq !== undefined) for (const notify of this.listeners) notify(row.thread, row.type);
    return seq;
  }

  read({ after = 0, limit = 100, prefix = "", q = "" }: EventQuery, types: ReadonlyArray<string>, id?: string) {
    const last = lastEvent.runSync(this.sql)?.seq ?? 0;
    if (last <= after) return { events: [], next: after, more: false };
    const rows = readEvents.runSync(this.sql, {
      after,
      size: limit + 1,
      types: JSON.stringify(types),
      prefix,
      ...search(id === undefined, last - after > limit, prefix, types, q),
    });
    const hits = rows[0]?.hits ?? 0;
    if (rows.length > limit) rows.pop();
    const more = hits > rows.length;
    const next = more ? rows.at(-1)?.seq : last;
    const events = rows.map(({ seq, t, type, data, thread, source }) =>
      parse({
        thread: id ?? thread,
        seq: source ?? seq,
        t,
        type,
        data: json(
          data === "null" ? Array.from(this.kv.list<string>({ prefix: `part:${seq}:` }), ([, s]) => s).join("") : data
        ),
      })
    );
    return { events, next: Math.max(after, next ?? 0), more };
  }

  async poll(query: EventQuery, id?: string, ended?: () => boolean) {
    const available = id === undefined ? [...activity] : names;
    const types: ReadonlyArray<string> = (query.types ?? "*").split(",").flatMap((filter) => {
      const f = filter.trim();
      const matches = available.filter((name) => (f.endsWith("*") ? name.startsWith(f.slice(0, -1)) : name === f));
      if (!matches.length) {
        throw new Invalid({
          error: `query.types: ${f.slice(0, 48) || "Empty type"} unavailable here. Use ${available.join(", ")}`,
        });
      }
      return matches;
    });
    const read = (after = query.after) => {
      const page = this.read({ ...query, after }, types, id);
      return { ...page, done: !page.more && ended?.() === true };
    };
    let page = read();
    const wait = Math.min(query.wait ?? 0, 55);
    const pending = () => !page.events.length && !page.done;
    if (!wait || !pending()) return page;
    const changed = Latch.makeUnsafe();
    const notify: Listener = (thread, type) => {
      if (!thread.startsWith(query.prefix ?? "")) return;
      if (type === "thread.ended" || types.includes(type)) changed.openUnsafe();
    };
    this.listeners.add(notify);
    await changed.await.pipe(
      Effect.andThen(changed.close),
      Effect.andThen(
        Effect.sync(() => {
          page = read(page.next);
        })
      ),
      Effect.repeat({ while: pending }),
      Effect.timeoutOption(wait * 1000),
      Effect.ensuring(Effect.sync(() => this.listeners.delete(notify))),
      Effect.runPromise
    );
    return page;
  }
}
