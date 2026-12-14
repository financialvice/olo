import { existsSync } from "node:fs";
import { chmod, mkdir, rename, rm } from "node:fs/promises";

import { Cache, Duration, Effect, Exit, Schedule, Schema } from "effect";

import versions from "./harnesses.json" with { type: "json" };

type Name = keyof typeof versions;

const home = process.env.HOME ?? "";
const mac = process.platform === "darwin";
const arm = process.arch === "arm64";
const os = mac ? "darwin" : "linux";
const cpu = arm ? "arm64" : "x64";
const triple = `${arm ? "aarch64" : "x86_64"}-${mac ? "apple-darwin" : "unknown-linux-musl"}`;
const cache = mac ? `${home}/Library/Caches/olo` : `${process.env.XDG_CACHE_HOME ?? `${home}/.cache`}/olo`;
const manifest = Schema.decodeUnknownSync(
  Schema.Struct({ platforms: Schema.Record(Schema.String, Schema.Struct({ checksum: Schema.String })) })
);

const get = async (url: string) => {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  return r;
};

const untar = async (url: string, dir: string) => {
  const p = Bun.spawn(["tar", "-xz", "-C", dir], { stdin: await get(url) });
  if ((await p.exited) !== 0) throw new Error(`untar ${url}`);
};

const steps: Record<Name, (dir: string) => Promise<void>> = {
  claude: async (dir) => {
    const url = `https://downloads.claude.ai/claude-code-releases/${versions.claude}`;
    const [m, r] = await Promise.all([get(`${url}/manifest.json`), get(`${url}/${os}-${cpu}/claude`)]);
    const sum = manifest(await m.json()).platforms[`${os}-${cpu}`]?.checksum;
    const file = Bun.file(`${dir}/claude`);
    await Bun.write(file, r);
    const hash = new Bun.CryptoHasher("sha256");
    for await (const chunk of file.stream()) hash.update(chunk);
    if (hash.digest("hex") !== sum) throw new Error("claude: bad checksum");
    await chmod(`${dir}/claude`, 0o755);
  },
  codex: async (dir) => {
    const url = `https://github.com/openai/codex/releases/download/rust-v${versions.codex}`;
    await Promise.all(
      ["codex", "codex-code-mode-host"].map(async (b) => {
        await untar(`${url}/${b}-${triple}.tar.gz`, dir);
        await rename(`${dir}/${b}-${triple}`, `${dir}/${b}`);
      })
    );
  },
  agy: async (dir) => {
    const url = `https://storage.googleapis.com/antigravity-public/antigravity-cli/${versions.agy}`;
    await untar(`${url}/${os}-${arm ? "arm" : cpu}/cli_${mac ? "mac" : os}_${cpu}.tar.gz`, dir);
    await rename(`${dir}/antigravity`, `${dir}/agy`);
  },
};

const bin = (name: Name) => `${cache}/${name}/${versions[name]}`;
const one = Effect.fn("Install.harness")(
  function* installOne(name: Name) {
    const dir = bin(name);
    if (yield* Effect.promise(async () => await Bun.file(`${dir}/${name}`).exists())) return dir;
    const tmp = `${dir}.${crypto.randomUUID()}`;
    yield* Effect.acquireRelease(
      Effect.promise(async () => await mkdir(tmp, { recursive: true })),
      () => Effect.promise(async () => await rm(tmp, { recursive: true, force: true }))
    );
    yield* Effect.tryPromise(async () => await steps[name](tmp));
    yield* Effect.promise(async () => await rename(tmp, dir));
    return dir;
  },
  Effect.scoped,
  Effect.retry({ times: 2, schedule: Schedule.exponential("1 second") })
);

const harnesses: ReadonlyArray<Name> = ["claude", "codex", "agy"];
export const bins = harnesses.map(bin);
export const missing = () => harnesses.filter((name) => !existsSync(`${bin(name)}/${name}`));
const installs = Effect.runSync(
  Cache.makeWith(one, {
    capacity: harnesses.length,
    timeToLive: (exit) => (Exit.isSuccess(exit) ? Duration.infinity : Duration.zero),
  })
);
export const install = (target: string) => {
  const name = harnesses.find((n) => n === target);
  return name === undefined ? Effect.fail(new Error("Unknown harness")) : Cache.get(installs, name);
};

if (import.meta.main) await Effect.runPromise(Effect.forEach(harnesses, one, { concurrency: "unbounded" }));
