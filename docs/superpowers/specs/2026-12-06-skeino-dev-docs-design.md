# skeino.dev docs: domain + premium theme — design

Date: 2026-12-06 · Size: small change (short design)

## Intent

Serve the skeino docs at **skeino.dev** (owner bought the domain) and replace the
current look, which reads as naive (loud indigo→violet gradient, stock Material
inner pages, unstyled hero buttons), with the calm look of the owner's landing
canvas (claude.ai artifact `MTPR9jQu8DTEz9F5KEAhBE`, `project/Main.dc.html`).

## Goals

- skeino.dev serves the whole site; `ranjitjana027.github.io/skeino/...` keeps
  working by redirecting to the same path on skeino.dev.
- Home page = the canvas: header with wave logo, hero + `pip install skeino`
  + code card, four feature cards, open source vs Skeino Cloud, dark contact band,
  footer with the LangChain trademark notice.
- Every docs page shares the canvas's palette, type and logo.

## Non-goals

- No content rewrite of the docs pages; no new pages beyond what the home needs.
- No move off MkDocs Material (Zensical migration is a separate decision).
- No hosting change: stays on GitHub Pages via `.github/workflows/docs.yml`.

## Anti-goals

- Gradient washes, glow, emoji, left-border cards: the "AI template" look.
- Breaking any existing docs URL.

## Approaches

- **A. One MkDocs site at skeino.dev (picked).** Canvas becomes the home
  template; docs keep today's paths; GitHub redirects old links path-for-path.
- B. Static landing at `/`, docs at `/docs/`: cleaner split, but every old link
  breaks without redirect stubs, and two things to keep styled alike.
- C. `docs.skeino.dev`: needs a second repo or host (Pages serves one domain per
  repo). Dropped.

Owner picked A: keeps links, one build, one source of truth.

## Design

- **Domain:** `site_url: https://skeino.dev/`; custom domain set on the repo's
  Pages settings (with an Actions deploy a `CNAME` file is ignored, so the setting
  is what counts); add `docs/CNAME` anyway as a record. Owner adds DNS at the
  registrar: apex `A` 185.199.108–111.153 (+ `AAAA` 2606:50c0:8000–8003::153),
  `www` `CNAME` → `ranjitjana027.github.io`; then "Enforce HTTPS" (per GitHub Pages docs; verify at setup time).
- **Tokens** (from the canvas): ground `#F6F6F3`, surface `#FFFFFF`/`#FBFBF9`,
  ink `#15171A`, muted `#4A5058`, line `#E4E5E1`, accent teal `#0B6E5B`
  (hover `#084F42`, tint `#E1F0EC`). Headings Space Grotesk, body Inter, code
  JetBrains Mono (already the Material fonts).
- **Dark mode (my call):** keep the toggle; dark built from the canvas's dark
  band: ground `#15171A`, accent `#7FD1BC`, code tokens as on the canvas.
- **Home:** `overrides/home.html` rewritten to the canvas's sections, as real
  links/buttons styled by our CSS (fixes today's unstyled hero buttons). Hero
  code uses `checkpointer_scheme`/`checkpointer_uri` (today's `postgres_uri` is
  wrong). Docs links become relative (`getting-started/`), not github.io.
- **Docs pages:** Material header/sidebar/TOC/code blocks/admonitions/tables/
  tabs restyled to the tokens; logo = canvas wave mark as
  `overrides/.icons/skeino/logo.svg`, wired as `theme.icon.logo: skeino/logo`
  (inline `currentColor` icon); favicon stays `docs/assets/favicon.svg`.
- **Version badge (my call):** drop "v5.0" (a hardcoded version literal goes
  stale); badge reads "Open source · Apache 2.0".
- `exclude_docs: superpowers/` so specs/plans are not published.

## Left to the builder

- Exact CSS selectors and spacing; responsive breakpoints (home must work at
  phone width).
- Whether the docs index content below the hero stays (yes unless it duplicates
  the canvas sections; drop duplicates).

## Owner actions (outside the repo)

- DNS records above; Pages custom domain + Enforce HTTPS (I can set the domain
  via `gh api` if asked).
- `hello@skeino.dev` mailbox must exist before the Contact buttons go live.
