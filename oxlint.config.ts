import landmines from "@interfere/landmines/configs/all.json" with { type: "json" };
import { defineConfig } from "oxlint";
import antiSlop from "ultracite/oxlint/anti-slop";
import core from "ultracite/oxlint/core";

export default defineConfig({
  env: core.env,
  extends: [core, antiSlop, landmines],
  ignorePatterns: core.ignorePatterns,
  options: { typeAware: true },
  rules: {
    "anti-slop/require-readable-spacing": "off",
    "landmines/padding-between-statements": "off",
    curly: ["error", "multi-line"],
    "max-classes-per-file": "off",
    "class-methods-use-this": "off",
    "no-await-in-loop": "off",
    "no-plusplus": "off",
    "no-redeclare": "off",
    "landmines/max-exports-per-module": "off",
    "landmines/max-file-lines": "off",
    "promise/avoid-new": "off",
    "typescript/strict-boolean-expressions": "off",
    "typescript/no-confusing-void-expression": "off",
  },
});
