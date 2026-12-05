import { bindings, defineConfig, defineContainer, exports } from "cf/config";

import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

const workspace = defineContainer({
  name: "exp-olo-lint-workspace",
  schedulingPolicy: "durable-object",
  images: { base: { dockerfile: "./agent/Dockerfile", buildContext: "./agent" } },
});

export default defineConfig({
  accountId: "184fe0b2eaa6ede8e6747e3bbb3eeeb4",
  worker: {
    name: "exp-olo-lint",
    entrypoint,
    compatibilityDate: "2026-12-04",
    compatibilityFlags: ["nodejs_als"],
    env: { OLO_TOKEN: bindings.secret(), VERSION: bindings.versionMetadata() },
    exports: {
      Workspace: exports.durableObject({ storage: "sqlite", container: workspace }),
      Session: exports.durableObject({ storage: "sqlite" }),
      Account: exports.durableObject({ storage: "sqlite" }),
      User: exports.durableObject({ storage: "sqlite" }),
      Key: exports.durableObject({ storage: "sqlite" }),
    },
  },
  containers: [workspace],
});
