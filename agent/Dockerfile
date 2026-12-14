FROM oven/bun:1
RUN apt-get update && apt-get install -y --no-install-recommends bash bubblewrap ca-certificates curl git jq procps python3 ripgrep && rm -rf /var/lib/apt/lists/*
COPY dist/install.js /olo/install.js
RUN bun /olo/install.js
WORKDIR /work
