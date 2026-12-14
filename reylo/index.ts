import reylo from "reylo/esbuild";

await Bun.build({
  entrypoints: ["migrate.ts"],
  files: { "migrate.ts": 'export { migrate } from "reylo"' },
  conditions: ["workerd"],
  plugins: [reylo()],
  outdir: "./reylo/dist",
});
