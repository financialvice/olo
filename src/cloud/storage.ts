import { Array, Effect, Schema, Stream } from "effect";

import state from "../../agent/dist/state.txt";
import { Conflict, FilePath } from "../api.ts";
import type { User, Entry } from "../users.ts";
import { attempt, quote } from "../util.ts";
import type { Transfer } from "../wire.ts";
import type { Bucket } from "./cloudflare.ts";

const entryPath = FilePath.check(Schema.isPattern(/^(?:work|homes)\//u));
const row = Schema.Struct({
  path: entryPath,
  mode: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 511 })),
  bytes: Schema.optional(Schema.Int),
  hash: Schema.optional(Schema.String),
  link: Schema.optional(Schema.String),
});
const scan = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      base: Schema.String,
      rows: Schema.Array(row),
      removed: Schema.NullOr(Schema.Array(entryPath)),
    })
  )
);
export interface Snapshot {
  entries: Map<string, Entry>;
  base?: string;
}
export const snapshot = (rows: Array<Entry>) => ({ entries: new Map(rows.map((e) => [e.path, e])) });
const chunk = 2 ** 21;
type Pack = Array.NonEmptyArray<Entry>;
const batchPacks = function* batchPacks(groups: Iterable<Pack>) {
  let block: Array<Pack> = [];
  let count = 0;
  let bytes = 0;
  for (const files of groups) {
    const size = files.reduce((sum, file) => sum + (file.bytes ?? 0), 0);
    if (
      Array.isArrayNonEmpty(block) &&
      (bytes + size > chunk ||
        count + files.length > 2048 ||
        files[0].path.startsWith("work/") !== block[0][0].path.startsWith("work/"))
    ) {
      yield block;
      block = [];
      count = 0;
      bytes = 0;
    }
    block.push(files);
    bytes += size;
    count += files.length;
  }
  if (Array.isArrayNonEmpty(block)) yield block;
};
type Run = (cmd: string, stdin: string) => Promise<{ code: number; out: string }>;

const diff = (entries: Map<string, Entry>, { rows, removed }: ReturnType<typeof scan>) => {
  const missing = new Set(removed ?? entries.keys());
  const changes = new Map<string, Entry | undefined>();
  const uploads: Array<Entry> = [];
  for (const e of rows) {
    const prev = entries.get(e.path);
    missing.delete(e.path);
    if (prev && e.hash === prev.hash && e.mode === prev.mode && e.link === prev.link) continue;
    const next: Entry =
      e.hash !== undefined && e.hash === prev?.hash ? { ...e, blob: prev.blob, offset: prev.offset } : e;
    changes.set(e.path, next);
    if (next.hash !== undefined && next.blob === undefined) uploads.push(next);
  }
  for (const path of missing) changes.set(path, undefined);
  return { changes, uploads };
};

type Staged = Array<[path: string, blob: string]>;
export const publish = async <A>(
  user: DurableObjectStub<User>,
  staged: Staged,
  commit: () => PromiseLike<A>,
  id?: string
) => {
  try {
    await commit();
  } catch (error) {
    if (!staged.length || !(await user.confirmUpload(staged, id))) throw error;
  }
};

const act = (run: Run, input: Transfer) =>
  attempt(async () => {
    const r = await run(`bun -e ${quote(state)}`, JSON.stringify(input));
    if (r.code === 3) throw new Conflict({ error: "file changed during checkpoint" });
    if (r.code !== 0) throw new Error(`file transfer failed: ${r.out.slice(-250)}`);
    return r.out;
  });

const unpack = Effect.fnUntraced(function* unpack(bucket: Bucket, run: Run, files: Pack) {
  const [file] = files;
  const { blob } = file;
  if (blob === undefined) return files;
  const object = yield* attempt(async () => await bucket.get(blob));
  if (!object) return yield* Effect.fail(new Error("missing checkpoint data"));
  if (object.size <= chunk) {
    const bytes = new Uint8Array(yield* attempt(async () => await object.arrayBuffer()));
    return files.map((e) => {
      const start = e.offset ?? 0;
      const end = start + (e.bytes ?? 0);
      if (end > bytes.length) throw new Error("incomplete checkpoint data");
      return { ...e, data: bytes.subarray(start, end).toBase64() };
    });
  }
  const reader = yield* Effect.acquireRelease(
    Effect.sync(() => object.body.getReader({ mode: "byob" })),
    (stream) => Effect.promise(async () => await stream.cancel())
  );
  if (file.bytes !== object.size) return yield* Effect.fail(new Error("incomplete checkpoint data"));
  for (let offset = 0; offset < object.size; offset += chunk) {
    const length = Math.min(chunk, object.size - offset);
    const { value } = yield* attempt(async () => await reader.read(new Uint8Array(length), { min: length }));
    if (value?.byteLength !== length) return yield* Effect.fail(new Error("incomplete checkpoint data"));
    const mode = offset + length === object.size ? file.mode : 384;
    yield* act(run, { write: [{ ...file, append: offset > 0, mode, data: value.toBase64() }] });
  }
  return [];
}, Effect.scoped);

export const restore = Effect.fn("Files.restore")(function* restore(bucket: Bucket, prior: Snapshot, run: Run) {
  const packs = Map.groupBy(prior.entries.values(), (e) => e.blob);
  const childrenBeforeParents = packs.get(undefined)?.toReversed() ?? [];
  packs.delete(undefined);
  yield* Effect.forEach(
    batchPacks(packs.values().filter(Array.isArrayNonEmpty)),
    Effect.fnUntraced(function* writeBatch(group) {
      const files = yield* Effect.forEach(group, (rows) => unpack(bucket, run, rows), { concurrency: 6 });
      const write = files.flat();
      if (write.length) yield* act(run, { write });
    }),
    { concurrency: 3, discard: true }
  );
  for (const write of Array.chunksOf(childrenBeforeParents, 2048)) yield* act(run, { write });
  return prior;
});

const pack = Effect.fnUntraced(function* pack(bucket: Bucket, run: Run, blob: string, group: Pack) {
  const [first] = group;
  const size = first.bytes ?? 0;
  if (size > chunk) {
    const stream = new FixedLengthStream(size);
    const source = Stream.range(0, Math.ceil(size / chunk) - 1).pipe(
      Stream.mapEffect((i) => act(run, { range: [first.path, i * chunk, Math.min((i + 1) * chunk, size)] })),
      Stream.map((s) => Uint8Array.fromBase64(s)),
      Stream.toReadableStream
    );
    yield* Effect.all(
      [
        attempt(async (signal) => await source.pipeTo(stream.writable, { signal })),
        attempt(async () => await bucket.put(blob, stream.readable, { sha256: first.hash })),
      ],
      { concurrency: 2, discard: true }
    );
    first.blob = blob;
    return;
  }
  const data = yield* act(run, { read: group.map((e) => [e.path, e.hash]) });
  const bytes = Uint8Array.fromBase64(data);
  let offset = 0;
  for (const entry of group) {
    entry.blob = blob;
    entry.offset = offset;
    offset += entry.bytes ?? 0;
  }
  if (bytes.length !== offset) yield* Effect.fail(new Error("incomplete checkpoint data"));
  yield* attempt(async () => await bucket.put(blob, bytes));
});

export const checkpoint = Effect.fn("Files.checkpoint")(function* checkpoint(
  bucket: Bucket,
  user: DurableObjectStub<User>,
  id: string,
  prior: Snapshot,
  run: Run
) {
  const delta = scan(yield* act(run, { base: prior.base }));
  const { base } = delta;
  const { entries } = prior;
  const { changes, uploads } = diff(entries, delta);
  if (!changes.size) return { base, entries };
  const staged: Staged = [];
  yield* Effect.validate(
    batchPacks(uploads.values().map(Array.of)),
    (files) => {
      const group = Array.flatten(files);
      const blob = crypto.randomUUID();
      staged.push([group[0].path, blob]);
      return pack(bucket, run, blob, group);
    },
    { concurrency: 3, discard: true }
  ).pipe(
    Effect.mapError(([cause]) => cause),
    Effect.onError(() => Effect.promise(async () => await bucket.delete(staged.map(([, blob]) => blob))))
  );
  yield* attempt(async () => await publish(user, staged, async () => await user.commit(id, changes), id));
  for (const [path, entry] of changes) {
    if (entry) entries.set(path, entry);
    else entries.delete(path);
  }
  return { base, entries };
});
