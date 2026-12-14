# Developing Olo

## Run locally

Use Bun and a running Docker daemon. Start the API with a disposable key in one shell.

```sh
bun install --frozen-lockfile
export OLO_DEV_KEY="$(openssl rand -hex 32)"
bun run dev --stage local
```

[Alchemy](./alchemy.run.ts) runs the Worker, SQLite Durable Objects and the host [container](https://alchemy.run/cloudflare/compute/containers/) locally. Use the printed URL. Only the key hash is bound to the local Worker. Set your client’s bearer token to the original key. Local state is independent of production accounts and machines. You can create a host and use its shell without a subscription.

## Build against the API

[Api](./src/api.ts) is the public contract. Define an endpoint, its request, success and error schemas there, then implement it in the matching [handler group](./src/index.ts). [HttpApiBuilder](https://effect.website/docs/v4/api/effect/http-api/HttpApiBuilder) checks the handlers and serves `GET /openapi.json`. Export the same [OpenAPI](https://effect.website/docs/v4/api/effect/http-api/OpenApi) document offline with Bun.

```sh
bun -e 'import { Api } from "./src/api.ts"; import { OpenApi } from "effect/http-api"; console.log(JSON.stringify(OpenApi.fromApi(Api)))' > /tmp/olo.json
```

Effect clients can import `Api` from `olo/api` and pass it straight to `HttpApiClient.make`. See the [Effect UI example](./examples/effect-ui/olo.ts). Other clients can use the JSON document. Omit `host` when creating a thread for a new cloud machine. Reuse a host ID to share a machine, and set `cwd` to separate projects.

## Runtime boundaries

- The Worker builds a single router. Authentication supplies a request-scoped principal, which selects the user’s objects. The agent download and WebSocket upgrade use private protocols.
- A thread persists its inbox, event cursor and native session identity in SQLite. Effect coordinates active work with semaphores and deferred replies. Cloudflare owns alarms, RPC and [WebSocket hibernation](https://developers.cloudflare.com/durable-objects/best-practices/websockets/).
- Embed the [Bun host](./agent/host.ts) via `host(options)` in an Effect program or `runHost({ ...options, signal })` at a Promise boundary. Interrupt the fiber or abort the signal to release its child process. Treat pairing keys like shell access.

Run `bun run typecheck`, `bun run lint`, `bun run --cwd examples typecheck` and `bun run --cwd examples build` before deploying.
