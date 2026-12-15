import { readdirSync, rmSync } from "node:fs";

import { REGIONS } from "@distilled.cloud/archil/Credentials";

const { dir } = import.meta;
const origin = "https://olo.clad-health.workers.dev";
const hosted = Boolean(process.env.OLO_SENDER);
const marks = new Bun.Glob("marks/{*.svg,*.woff2,OFL.txt}");
const assets = new Map<string, string>();
for (const file of ["style.css", "olo.svg", "allo.woff2", "OFL.txt", ...marks.scanSync(dir)]) {
  assets.set(`/docs/${file}`, `${dir}/${file}`);
}

const readPage = async (file: string) => {
  const source = await Bun.file(`${dir}/${file}`).text();
  const title = /^# (?<title>.+)/u.exec(source.trim())?.groups?.title;
  if (title === undefined) throw new Error(`${file} needs a # heading`);
  const body = Bun.markdown.html(source, { headings: { ids: true } });
  return { path: `/docs/${file.slice(0, -3)}/`, title, source, body };
};

const cover = (body: string) => {
  const logos = { Codex: "openai", Claude: "claude", Antigravity: "antigravity" };
  return body.replace(/Codex[^<]*Antigravity/u, (names) => {
    let displays = names;
    for (const [name, logo] of Object.entries(logos)) {
      const image = `<img src="/docs/marks/${logo}.svg" alt="">`;
      const screen = `<span class="agent ${logo}">${image}${name}</span>`;
      displays = displays.replace(new RegExp(`${name}(?<comma>,?)`, "u"), `<span>${screen}$<comma></span>`);
    }
    return `<span class="displays">${displays}</span>`;
  });
};

const favicon = await Bun.file(`${dir}/olo.svg`).text();
const logo = favicon.replace(/<style>.*?<\/style>/u, "");
const reflection = `<script>
for (const display of document.querySelectorAll(".agent")) {
  display.onpointermove = event => display.style.setProperty("--x", event.offsetX / display.offsetWidth);
}
</script>`;

const layout = (title: string, content: string, kind: "cover" | "reading" | "login") => `<!doctype html>
<html lang="en" class="${kind}">
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>${Bun.escapeHTML(title)} · ${kind === "login" ? "olo" : "Docs"}</title>
${kind === "login" ? '<meta name="robots" content="noindex">' : '<link rel="alternate" type="text/markdown" href="index.md">'}<link rel="describedby" href="/llms.txt">
<link rel="icon" href="/docs/olo.svg">
<link rel="preload" href="/docs/allo.woff2" as="font" type="font/woff2" crossorigin>
${kind === "cover" ? '<link rel="preload" href="/docs/marks/doto.woff2" as="font" type="font/woff2" crossorigin>' : ""}
<link rel="stylesheet" href="/docs/style.css">
<header>
  <a href="/" class="logo" aria-label="olo">${logo}</a>
  <a href="/docs/olo/">Docs</a>
  <a href="/login/"${kind === "login" ? ' aria-current="page"' : ""}>Account</a>
</header>
<main>${content}</main>
${kind === "cover" ? reflection : ""}
</html>`;

const site = async (url: string) => {
  const home = await readPage("index.md");
  const files = readdirSync(dir)
    .filter((name) => name !== "index.md" && name !== "olo.md" && /^[a-z0-9][a-z0-9-]*\.md$/u.test(name))
    .toSorted();
  const docs = await Promise.all(["olo.md", ...files].map(readPage));
  const pages = new Map<string, string>();
  const landing = layout("olo", cover(home.body), "cover");
  for (const path of ["/", "/docs/"]) {
    pages.set(`${path}index.html`, landing);
    pages.set(`${path}index.md`, home.source);
  }

  const links = ["- [Docs](/index.md)"];
  const template = await Bun.file(`${dir}/../examples/login.html`).text();
  const login = template.replace("$AUTH", hosted ? "email" : "key").replace(
    "$REGIONS",
    Object.keys(REGIONS)
      .map((region) => `<option>${region}</option>`)
      .join("")
  );
  const script = /<script type="module">(?<body>[\s\S]*?)<\/script>/u.exec(login)?.groups?.body;
  if (script === undefined) throw new Error("Missing portal script");
  const hash = new Bun.CryptoHasher("sha256").update(script).digest("base64");
  pages.set("/login/index.html", layout("Account", login, "login"));
  pages.set(
    "/_headers",
    `/login/*
  X-Frame-Options: DENY
  Content-Security-Policy: default-src 'self'; script-src 'sha256-${hash}'; connect-src 'self' https://*.workers.dev; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'; object-src 'none'
  Referrer-Policy: no-referrer
  Cache-Control: no-store
`
  );
  for (const page of docs) {
    const nav = docs
      .map(
        ({ path, title }) =>
          `<a href="${path}"${path === page.path ? ' aria-current="page"' : ""}>${Bun.escapeHTML(title)}</a>`
      )
      .join("");
    const content = `<nav aria-label="Docs">${nav}</nav><article>${page.body}</article>`;
    pages.set(`${page.path}index.html`, layout(page.title, content, "reading"));
    pages.set(`${page.path}index.md`, page.source);
    const label = page.title.replaceAll(/[[\]\\]/gu, String.raw`\$&`);
    links.push(`- [${label}](${page.path}index.md)`);
  }
  links.push(
    `- [\`curl -fsSL ${url}/install | bash\`](/install)`,
    ...(hosted ? ["- [`olo login`](/login/)"] : []),
    "- [OpenAPI](/openapi.json)",
    "- [POST /feedback](/openapi.json#/paths/~1feedback/post)"
  );
  pages.set("/llms.txt", `# olo\n\n> ${home.title}\n\n## Docs\n\n${links.join("\n")}\n`);
  return pages;
};

if (Bun.argv.includes("--serve")) {
  Bun.serve({
    hostname: "127.0.0.1",
    port: 4141,
    async fetch(request) {
      const { pathname } = new URL(request.url);
      if (pathname === "/openapi.json" || pathname === "/install") return Response.redirect(origin + pathname);
      if (pathname === "/docs") return Response.redirect("/docs/");
      const path = pathname.endsWith("/") ? `${pathname}index.html` : pathname;
      const asset = assets.get(path);
      if (asset !== undefined) return new Response(Bun.file(asset));
      const pages = await site(origin);
      const body = pages.get(path);
      if (body === undefined) return new Response(null, { status: 404 });
      return new Response(body, { headers: { "content-type": Bun.file(path).type } });
    },
  });
  process.stdout.write("http://127.0.0.1:4141/\n");
} else {
  const pages = await site("$OLO_URL");
  pages.set("/.assetsignore", "/llms.txt\n");
  const files = new Map<string, string | Bun.BunFile>(pages);

  for (const [url, file] of assets) files.set(url, Bun.file(file));
  const output = `${dir}/dist`;
  rmSync(output, { recursive: true, force: true });
  await Promise.all([...files].map(async ([path, body]) => await Bun.write(output + path, body)));
}
