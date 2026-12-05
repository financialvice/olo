import { chmod, mkdir, rename, rm } from "node:fs/promises";

import { Schema } from "effect";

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
    const bin = new Uint8Array(await r.arrayBuffer());
    if (new Bun.CryptoHasher("sha256").update(bin).digest("hex") !== sum) throw new Error("claude: bad checksum");
    await Bun.write(`${dir}/claude`, bin);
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
    await untar(`${url}/${os}-${cpu}/cli_${os}_${cpu}.tar.gz`, dir);
    await rename(`${dir}/antigravity`, `${dir}/agy`);
  },
};

const one = async (name: Name) => {
  const dir = `${cache}/${name}/${versions[name]}`;
  if (await Bun.file(`${dir}/${name}`).exists()) return dir;
  const tmp = `${dir}.${process.pid}`;
  await rm(tmp, { recursive: true, force: true });
  await mkdir(tmp, { recursive: true });
  await steps[name](tmp);
  await rename(tmp, dir);
  return dir;
};

export const install = async () =>
  await Promise.all((mac ? (["claude", "codex"] as const) : (["claude", "codex", "agy"] as const)).map(one));

if (import.meta.main) await install();
