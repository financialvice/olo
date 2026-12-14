# Olo examples

These templates are optional. The API never imports them. Run the following from the repository root after `bun install`.

## Browser clients

Set `OLO_URL` and `OLO_KEY` in your shell. Run `bun run --cwd examples build` followed by `bun examples/serve.ts`. Open [plain HTML](http://127.0.0.1:3131/html) or [Effect UI](http://127.0.0.1:3131/effect-ui). The loopback server proxies API calls and keeps the key out of both browser bundles. Run `bun run --cwd examples typecheck` to check the examples separately.

## Mac host

With Bun and the Swift toolchain installed, run `examples/mac/install.sh`. It installs `~/Applications/Olo.app` and the per-user `health.clad.olo` LaunchAgent. Set `OLO_URL` before installation to use another trusted API origin.

Create a remote host, mint a pairing key and choose **Pair this Mac…**. Pairing lets that Olo account run commands as your macOS user. Closing the window leaves the host running. **Pause** stops its running processes.

The host runtime updates automatically when idle. Rerun the installer for native changes. To stop the login item, run `launchctl bootout gui/$(id -u)/health.clad.olo` and remove `~/Library/LaunchAgents/health.clad.olo.plist`.

## Codex sign-in

With the Codex CLI installed, set `OLO_URL` and `OLO_KEY` and run `bun examples/cli/olo.ts login codex`. Sign in once for the `codex` account. Cloud and paired hosts use that login. Your desktop Codex app keeps its own login.
