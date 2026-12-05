FROM oven/bun:1
RUN apt-get update && apt-get install -y --no-install-recommends bash ca-certificates curl git ripgrep jq procps && rm -rf /var/lib/apt/lists/*
COPY dist/install.js /olo/install.js
RUN bun /olo/install.js
COPY dist/agent.js /olo/agent.js
WORKDIR /workspace
