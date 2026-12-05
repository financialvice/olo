FROM oven/bun:1
RUN apt-get update && apt-get install -y --no-install-recommends bash ca-certificates curl git ripgrep jq procps && rm -rf /var/lib/apt/lists/*
ARG CODEX=0.174.0
RUN for b in codex codex-code-mode-host; do curl -fsSL https://github.com/openai/codex/releases/download/rust-v${CODEX}/$b-x86_64-unknown-linux-musl.tar.gz | tar -xz -C /usr/local/bin && mv /usr/local/bin/$b-x86_64-unknown-linux-musl /usr/local/bin/$b; done
RUN curl -fsSL https://antigravity.google/cli/install.sh | bash -s -- --dir /usr/local/bin
RUN curl -fsSL https://claude.ai/install.sh | bash && cp -L /root/.local/bin/claude /usr/local/bin/claude && rm -rf /root/.local /root/.claude* && claude --version && codex --version && agy --version
WORKDIR /workspace
CMD ["sleep", "infinity"]
