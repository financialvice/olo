FROM oven/bun:1
RUN apt-get update && apt-get install -y --no-install-recommends bash ca-certificates curl git ripgrep jq procps && rm -rf /var/lib/apt/lists/*
COPY harnesses.json /olo/harnesses.json
RUN v=$(jq -r .codex /olo/harnesses.json) && for b in codex codex-code-mode-host; do curl -fsSL https://github.com/openai/codex/releases/download/rust-v$v/$b-x86_64-unknown-linux-musl.tar.gz | tar -xz -C /usr/local/bin && mv /usr/local/bin/$b-x86_64-unknown-linux-musl /usr/local/bin/$b; done
RUN v=$(jq -r .agy /olo/harnesses.json) && curl -fsSL https://storage.googleapis.com/antigravity-public/antigravity-cli/$v/linux-x64/cli_linux_x64.tar.gz | tar -xz -C /usr/local/bin antigravity && mv /usr/local/bin/antigravity /usr/local/bin/agy
RUN v=$(jq -r .claude /olo/harnesses.json) && u=https://downloads.claude.ai/claude-code-releases/$v && curl -fsSL $u/linux-x64/claude -o /usr/local/bin/claude && echo "$(curl -fsSL $u/manifest.json | jq -r '.platforms["linux-x64"].checksum')  /usr/local/bin/claude" | sha256sum -c && chmod +x /usr/local/bin/claude
RUN claude --version && codex --version && agy --version
WORKDIR /workspace
CMD ["sleep", "infinity"]
