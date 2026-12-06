# skeino.dev docs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

Status: implemented on docs/skeino-dev.

**Goal:** Serve the docs at skeino.dev with the landing canvas's calm look on the home page and every docs page.

**Architecture:** Same MkDocs Material site, same Pages workflow. `mkdocs.yml` gets the new `site_url`, logo and exclusions; `docs/stylesheets/extra.css` is rewritten around the canvas tokens; `overrides/home.html` is rewritten to the canvas's sections.

**Tech Stack:** MkDocs 1.6 + Material, Jinja override, plain CSS.

**Spec:** `docs/superpowers/specs/2026-12-06-skeino-dev-docs-design.md`

## Global Constraints

- Branch `docs/skeino-dev` in a worktree off `origin/main`; never touch `fix/subgraph-event-names`.
- Tokens: ground `#F6F6F3`, surface `#FFFFFF`/`#FBFBF9`, ink `#15171A`, muted `#4A5058`, line `#E4E5E1`, accent `#0B6E5B` (hover `#084F42`, tint `#E1F0EC`); dark: ground `#15171A`, accent `#7FD1BC`.
- Fonts: Space Grotesk headings, Inter body, JetBrains Mono code.
- No gradient washes, glow, emoji, left-border cards.
- No docs URL changes; `poetry run mkdocs build --strict` stays green.
- Text contrast ≥ 4.5:1 in both schemes.

## Review Focus

- Phone width (390px): hero, cards, Cloud section and header must stack, no horizontal scroll. Checked in Task 3 step 4.
- Dark mode: every restyled surface (code, admonitions, tables, tabs, home sections) readable. Checked in Tasks 2 and 3.
- Links from home: all relative, resolve under both `mkdocs serve` (`/skeino/` base) and skeino.dev root. Checked in Task 3 step 3.
- API explorer page (`api-reference/explorer.md`) still renders inside the new chrome. Checked in Task 2 step 3.
- Search overlay and mobile drawer readable in both schemes. Checked in Task 2 step 3.

---

### Task 1: Domain, logo, exclusions

**Files:**
- Modify: `mkdocs.yml` (`site_url`, `theme.logo`, `theme.favicon`, `exclude_docs`)
- Create: `docs/CNAME` (`skeino.dev`), `overrides/.icons/skeino/logo.svg` (wired as `theme.icon.logo: skeino/logo`, currentColor), `docs/assets/favicon.svg` (canvas wave mark, stroke `#0B6E5B`)
- Create: `changelog.d/<id>.changed.md`: "Docs moved to https://skeino.dev; old github.io links redirect."

- [x] Step 1: Build now and confirm the gaps: `poetry run mkdocs build --strict -d /tmp/s && test -f /tmp/s/CNAME` → fails; `grep -c superpowers /tmp/s/sitemap.xml` → non-zero.
- [x] Step 2: Make the edits above; `site_url: https://skeino.dev/`; `exclude_docs: superpowers/`.
- [x] Step 3: Rebuild strict: `CNAME` exists with `skeino.dev`; sitemap has no `superpowers`; `grep -o 'rel="canonical" href="https://skeino.dev/[^"]*"' /tmp/s/getting-started/index.html` matches; header shows wave logo.
- [x] Step 4: Commit `docs: serve the site at skeino.dev`.

### Task 2: Theme tokens and docs pages

**Files:**
- Modify: `docs/stylesheets/extra.css` (full rewrite; hero styles move to Task 3's section of the same file)

**Interfaces:**
- Produces: CSS custom properties `--sk-ground`, `--sk-surface`, `--sk-ink`, `--sk-muted`, `--sk-line`, `--sk-accent`, `--sk-accent-hover`, `--sk-tint`, set per `[data-md-color-scheme="default"|"slate"]`; Task 3 uses only these.

- [x] Step 1: Screenshot `concepts/streaming/` at 1440px, light and dark, as the before.
- [x] Step 2: Rewrite: map tokens onto Material vars (`--md-primary-fg-color`, `--md-default-bg-color`, `--md-default-fg-color*`, `--md-accent-fg-color`, `--md-code-bg-color`, `--md-typeset-a-color`); header = ground background, ink text, bottom hairline (not a solid colour bar); sidebar/TOC muted text, active item accent; code blocks with 12px radius and line border; admonitions/tables/tabs on surface with line borders; headings Space Grotesk.
- [x] Step 3: Rebuild; check at 1440 and 390, light and dark: `concepts/streaming/`, `api-reference/http.md`, `api-reference/explorer/`, search overlay, mobile drawer. Contrast of muted text on ground ≥ 4.5:1.
- [x] Step 4: Commit `docs: calm theme from the skeino.dev canvas`.

### Task 3: Home page

**Files:**
- Modify: `overrides/home.html` (rewrite), `docs/index.md` (keep only content the canvas lacks: "Two ways in" tabs and "Explore the docs" cards), `docs/stylesheets/extra.css` (home section)

**Interfaces:**
- Consumes: Task 2's `--sk-*` vars.

- [x] Step 1: Rewrite `home.html` to the canvas sections, in order: hero (badge "Open source · Apache 2.0", h1 "Run your LangGraph agents on your own server.", lede, buttons "Contact us" → `mailto:hello@skeino.dev` and "Read the docs" → `getting-started/`, `$ pip install skeino`, code card with `checkpointer_scheme="postgres"`, `checkpointer_uri="postgresql://..."`); features (4 cards, copy from canvas); open source vs Skeino Cloud; dark contact band; trademark notice in the footer area. Material header stays (it carries search and the theme toggle). Links via `{{ '...' | url }}`.
- [x] Step 2: Home styles in `extra.css` under `.sk-home`; real `<a>` buttons with ≥44px height; grids `auto-fit, minmax(250px,1fr)` and `minmax(320px,1fr)`.
- [x] Step 3: Rebuild; `grep -c 'postgres_uri\|github.io' site/index.html` → 0; click every home link under `mkdocs serve` → no 404.
- [x] Step 4: Check 1440 and 390, light and dark: no horizontal scroll (`document.documentElement.scrollWidth <= innerWidth`), buttons styled.
- [x] Step 5: Commit `docs: skeino.dev landing as the home page`.

### After the tasks

- Review per erl AGENTS.md (triage → `/pr-review-toolkit:review-pr`), open PR, ask owner before merge.
- Owner: DNS records + Pages custom domain + Enforce HTTPS; `hello@skeino.dev` mailbox.
