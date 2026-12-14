import { existsSync, readFileSync } from "node:fs";
import { rm } from "node:fs/promises";

import { Effect } from "effect";

import { install } from "./install.ts";

const dir = await Effect.runPromise(install("codex"));
const out = "agent/dist/codex";
await rm(out, { recursive: true, force: true });
const cli = Bun.spawn([`${dir}/codex`, "app-server", "generate-ts", "--experimental", "--out", out]);
if ((await cli.exited) !== 0) throw new Error("Codex protocol generation failed");

const responses = new Map(
  Object.entries({
    "accountSession/list": "AccountSessions",
    "account/gatewayOAuth/cancel": "GatewayOAuthCancel",
    "account/logout": "LogoutAccount",
    "account/securitySetup/read": "GetAccountSecuritySetup",
    "account/workspaceMessages/read": "GetWorkspaceMessages",
    "config/batchWrite": "ConfigWrite",
    "config/value/write": "ConfigWrite",
    "config/mcpServer/reload": "McpServerRefresh",
    "modelProvider/default/set": "ConfigWrite",
    "externalAgentConfig/import/readHistories": "ExternalAgentConfigImportHistoriesRead",
  })
);
const requests = await Bun.file(`${out}/ClientRequest.ts`).text();
const scoped = [];
const results = [];
for (const [, method, params] of requests.matchAll(
  /"method": "(?<method>[^"]+)", id: RequestId, params\??: (?<params>\w+)/gu
)) {
  if (method === undefined || params === undefined) throw new Error("Unrecognized Codex request");
  const name =
    responses.get(method) ??
    (params === "undefined"
      ? method.replaceAll(/(?:^|\/)\w/gu, (part) => part.slice(-1).toUpperCase())
      : params.replace(/Params$/u, ""));
  const response = `${name}Response`;
  const v2 = existsSync(`${out}/v2/${response}.ts`);
  results.push(`"${method}": Codex.${v2 ? "v2." : ""}${response}`);
  if (params !== "undefined" && /\bthreadId\??:/u.test(readFileSync(`${out}/${v2 ? "v2/" : ""}${params}.ts`, "utf8"))) {
    scoped.push(method);
  }
}
await Bun.write(
  `${out}/methods.ts`,
  `import type * as Codex from "./index";
export type Results = {${results.join(";")}}
export const scoped = new Set<string>(${JSON.stringify(scoped)});
`
);
