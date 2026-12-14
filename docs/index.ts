import { readdirSync, rmSync } from "node:fs";

const base = "/docs/";
const { dir } = import.meta;
const page = (slug: string) => (slug === "index" ? base : `${base}${slug}/`);
const theme = `<button aria-label="Toggle theme" onclick="toggleTheme()">
<svg width="18" height="18" viewBox="0 0 20 20" aria-hidden="true"><circle cx="10" cy="10" r="8" fill="none" stroke="currentColor" stroke-width="1.5"/><path fill="currentColor" d="M10 2a8 8 0 0 0 0 16Z"/></svg></button>`;

const pages = async () => {
  const files = readdirSync(dir)
    .filter((name) => /^[a-z0-9][a-z0-9-]*\.md$/u.test(name))
    .toSorted((a, b) => Number(b === "olo.md") - Number(a === "olo.md") || a.localeCompare(b));
  return await Promise.all(
    files.map(async (file) => {
      const source = await Bun.file(`${dir}/${file}`).text();
      const title = /^# (?<title>.+)/u.exec(source.trim())?.groups?.title;
      if (title === undefined) throw new Error(`${file} needs a # heading`);
      return {
        slug: file.slice(0, -3),
        title,
        source,
        body: Bun.markdown.html(source, { headings: { ids: true } }),
      };
    })
  );
};

type Pages = Awaited<ReturnType<typeof pages>>;
const render = (current: Pages[number], docs: Pages) => {
  const { slug } = current;
  const home = slug === "index";
  const links = docs
    .filter((doc) => doc.slug !== "index")
    .map(
      (doc) =>
        `<a href="${page(doc.slug)}" ${slug === doc.slug ? 'aria-current="page"' : ""}>${Bun.escapeHTML(doc.title)}</a>`
    )
    .join("");
  return `<!doctype html>
<html lang="en">
<meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>${home ? "olo" : Bun.escapeHTML(current.title)} · Docs</title>
<link rel="alternate" type="text/markdown" href="index.md"><link rel="describedby" href="/llms.txt">
<link rel="icon" href="/docs/olo.svg"><link rel="stylesheet" href="/docs/style.css">
<script>
const system = matchMedia("(prefers-color-scheme: dark)");
const root = document.documentElement;
let theme = null;
try { theme = localStorage.getItem("theme") } catch {}
function applyTheme() {
  root.classList.toggle("dark", theme === null ? system.matches : theme === "dark");
}
function toggleTheme() {
  const dark = !root.classList.contains("dark");
  theme = dark === system.matches ? null : dark ? "dark" : "light";
  applyTheme();
  try {
    if (theme === null) localStorage.removeItem("theme");
    else localStorage.setItem("theme", theme);
  } catch {}
}
system.addEventListener("change", applyTheme);
applyTheme();
</script>
<header>
  <a class="brand" href="/"><img src="/docs/olo.svg" width="55" height="28" alt="olo">Docs</a>
  <a href="/openapi.json" target="_blank" rel="noopener">OpenAPI <svg width="13" height="13" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><path d="M3 13 13 3M4 3h9v9"/></svg></a>
  ${theme}
</header>
<main class="${home ? "cover" : "reading"}">
  <article>${current.body}</article>
  ${home ? '<img class="print" src="/docs/relay.webp" width="2172" height="724" alt="">' : ""}
  ${links === "" ? "" : `<nav aria-label="Docs">${links}</nav>`}
</main>
</html>`;
};

const site = async () => {
  const docs = await pages();
  const home = docs.find(({ slug }) => slug === "index");
  if (!home) throw new Error("Missing docs/index.md");
  const files = new Map<string, string | Bun.BunFile>();
  for (const file of ["style.css", "olo.svg", "relay.webp"]) files.set(base + file, Bun.file(`${dir}/${file}`));
  const links = ["- [Docs](/index.md)"];
  for (const doc of docs) {
    const path = page(doc.slug);
    const html = render(doc, docs);
    files.set(`${path}index.html`, html);
    files.set(`${path}index.md`, doc.source);
    if (doc === home) {
      files.set("/index.html", html);
      files.set("/index.md", home.source);
    } else {
      const label = doc.title.replaceAll(/[[\]\\]/gu, String.raw`\$&`);
      links.push(`- [${label}](${path}index.md)`);
    }
  }
  links.push("- [OpenAPI](/openapi.json)", "- [POST /feedback](/openapi.json#/paths/~1feedback/post)");
  files.set("/llms.txt", `# olo\n\n> ${home.title}\n\n## Docs\n\n${links.join("\n")}\n`);
  return files;
};

if (Bun.argv.includes("--serve")) {
  Bun.serve({
    hostname: "127.0.0.1",
    port: 4141,
    async fetch(request) {
      const { pathname } = new URL(request.url);
      if (pathname === "/openapi.json") return Response.redirect("https://olo.clad-health.workers.dev/openapi.json");
      if (pathname === "/docs") return Response.redirect(base);
      const path = pathname.endsWith("/") ? `${pathname}index.html` : pathname;
      const files = await site();
      const body = files.get(path);
      if (body === undefined) return new Response(null, { status: 404 });
      return new Response(body, { headers: { "content-type": Bun.file(path).type } });
    },
  });
  process.stdout.write("http://127.0.0.1:4141/\n");
} else {
  const files = await site();
  const output = `${dir}/dist`;
  rmSync(output, { recursive: true, force: true });
  await Promise.all([...files].map(async ([path, body]) => await Bun.write(output + path, body)));
}
