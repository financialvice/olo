import { Database } from "bun:sqlite";
import { chmodSync, lstatSync, mkdirSync, readlinkSync, symlinkSync, writeFileSync, readFileSync } from "node:fs";
import Path from "node:path";

import type { Transfer } from "../src/wire.ts";

const input: unknown = await Bun.stdin.json();
const isInput = (value: unknown): value is Transfer =>
  typeof value === "object" &&
  value !== null &&
  (!("write" in value) || Array.isArray(value.write)) &&
  (!("range" in value) || Array.isArray(value.range)) &&
  (!("read" in value) || Array.isArray(value.read));
if (!isInput(input)) throw new Error("Invalid transfer");
const digest = (s: string | Uint8Array) => Bun.SHA256.hash(s, "hex");
const file = (path: string) => `/${path}`;
const database = (path: string) => path.endsWith(".db") && path.startsWith("homes/");
const read = (path: string) => {
  if (database(path)) {
    using db = new Database(file(path), { readonly: true });
    return db.serialize();
  }
  return readFileSync(file(path));
};
if ("write" in input) {
  for (const { path, mode, link, data, append } of input.write) {
    const target = file(path);
    mkdirSync(Path.dirname(target), { recursive: true });
    if (link === undefined) {
      if (data === undefined) mkdirSync(target, { recursive: true });
      else writeFileSync(target, Buffer.from(data, "base64"), { flag: append === true ? "a" : "w" });
      chmodSync(target, mode);
    } else symlinkSync(link, target);
  }
} else if ("range" in input) {
  const [path, start, end] = input.range;
  const bytes = database(path) ? read(path).subarray(start, end) : await Bun.file(file(path)).slice(start, end).bytes();
  process.stdout.write(Buffer.from(bytes).toString("base64"));
} else if ("read" in input) {
  const fileChanged = 3;
  const parts = input.read.map(([path, hash]) => {
    const bytes = read(path);
    if (digest(bytes) !== hash) process.exit(fileChanged);
    return bytes;
  });
  process.stdout.write(Buffer.concat(parts).toString("base64"));
} else {
  const rows = [];
  for (const pattern of [
    "work/**/*",
    "homes/*/.codex/sessions/**/*.jsonl",
    "homes/*/.claude/projects/**/*.jsonl",
    "homes/*/.gemini/antigravity-cli/conversations/*.db",
  ]) {
    for (const path of new Bun.Glob(pattern).scanSync({
      cwd: "/",
      dot: true,
      onlyFiles: false,
      followSymlinks: false,
    })) {
      const stat = lstatSync(file(path));
      const mode = stat.mode % 512;
      if (stat.isSymbolicLink()) rows.push({ path, mode, link: readlinkSync(file(path)) });
      else if (stat.isDirectory()) rows.push({ path, mode });
      else if (stat.isFile()) {
        const data = stat.size > 2 ** 21 && !database(path) ? Bun.mmap(file(path), { shared: false }) : read(path);
        rows.push({ path, mode, bytes: data.byteLength, hash: digest(data) });
      }
    }
  }
  const cache = Bun.file("/tmp/olo-manifest");
  const metadata = Object.fromEntries(rows.map(({ path, ...entry }) => [path, entry]));
  const index = JSON.stringify(metadata);
  const base = digest(index);
  if (base === input.base) process.stdout.write(JSON.stringify({ base, rows: [], removed: [] }));
  else {
    const previous = input.base === undefined ? "" : await cache.text().catch(() => "");
    const parsed: unknown = digest(previous) === input.base ? JSON.parse(previous) : null;
    const old = parsed !== null && typeof parsed === "object" ? new Map<string, unknown>(Object.entries(parsed)) : null;
    const changed = rows.filter((e) => {
      const prior = old?.get(e.path);
      old?.delete(e.path);
      return !Bun.deepEquals(prior, metadata[e.path]);
    });
    await Bun.write(cache, index).catch(() => 0);
    process.stdout.write(JSON.stringify({ base, rows: changed, removed: old ? [...old.keys()] : null }));
  }
}
