import cloudflare from "@cloudflare/oxlint-config";
import landmines from "@interfere/landmines/configs/all.json" with { type: "json" };
import { defineConfig } from "oxlint";
import core from "ultracite/oxlint/core";

export default defineConfig({
  env: core.env,
  extends: [core, cloudflare, landmines],
  ignorePatterns: core.ignorePatterns,
  options: { typeAware: true },
  rules: {
    "landmines/padding-between-statements": "off",
    curly: ["error", "multi-line"],
    "max-classes-per-file": "off",
    "class-methods-use-this": ["error", { ignoreOverrideMethods: true }],
    "typescript/no-confusing-void-expression": "off",
    "no-plusplus": "off",
    "no-redeclare": "off",
    "landmines/max-exports-per-module": "off",
    "landmines/max-file-lines": "off",
  },
  overrides: [
    { files: ["agent/agent.ts"], rules: { "no-console": "off" } },
    { files: ["cloudflare.config.ts"], rules: { "import/no-namespace": "off" } },
  ],
});
