---
name: cut-release
description: >-
  Cut and publish a new skeino release: pick the semver bump, bump the version,
  collate changelog fragments with towncrier, build, open and merge the release
  PR, tag, and verify the PyPI publish. Use when asked to "release", "cut a
  release", "publish to PyPI", or ship the accumulated unreleased changes.
---

# Cut a skeino release

skeino publishes to PyPI via **Trusted Publishing**: pushing a `vX.Y.Z` tag
triggers `.github/workflows/publish.yml`, which builds and uploads. The release
itself is just a version bump + changelog collation merged to `main`, then a tag.

## 0. Create the release worktree

```bash
git fetch origin
git worktree add ../skeino-release -b release/next origin/main
cd ../skeino-release
sh scripts/setup-dev.sh python3.13
```

Follow `AGENTS.md` and `CONTRIBUTING.md`: never switch another agent's checkout.
Confirm `poetry env info --path` points to this worktree's `.venv` and
`skeino.__file__` to its `src/skeino`. Deactivate foreign environments and clear
Python import overrides before checks. Never remove a shared cached environment.

## 1. Decide the version (semver)

Read the version and fragments in this freshly fetched release worktree.
The version is **not** bumped per PR — decide it here at release time from the
pending `changelog.d/` fragments (`poetry run towncrier build --draft --version
0.0.0` previews them), bumping from `main`'s current `pyproject.toml` version:

- Any breaking change / a `removed` fragment → **major**.
- Any `added`/`changed` fragment → **minor**.
- Only `fixed`/docs/chore fragments → **patch**.

If unsure between two, ask the user. Confirm whether they want a real PyPI
publish (default yes) or a dry run.

## 2. Bump the release version

- Rename only your release branch with `git branch -m release/X.Y.Z`.
- `pyproject.toml`: set `version = "X.Y.Z"`.

## 3. Collate the changelog

```bash
poetry run towncrier build --yes --version X.Y.Z   # writes CHANGELOG.md, deletes fragments
```

This inserts `## [X.Y.Z] - <today>` under the towncrier marker and removes the
consumed `changelog.d/*.md`. Then **add the compare links** at the bottom of
`CHANGELOG.md` by hand (towncrier doesn't manage them):

```
[Unreleased]: https://github.com/ranjitjana027/skeino/compare/vX.Y.Z...HEAD
[X.Y.Z]: https://github.com/ranjitjana027/skeino/compare/v<prev>...vX.Y.Z
```

Update the existing `[Unreleased]` line to compare from the new tag, and keep the
older links. Sanity-check the rendered section.

## 4. Verify the build

```bash
poetry run ruff format --check . && poetry run ruff check . \
  && poetry run mypy src && poetry run bandit -r src && poetry run pytest --cov
rm -rf dist && poetry build      # expect skeino-X.Y.Z.tar.gz + ...-py3-none-any.whl
```

## 5. PR, merge, tag

```bash
git add pyproject.toml CHANGELOG.md changelog.d
git commit -m "chore(release): X.Y.Z"
git push -u origin release/X.Y.Z
release_body="$(mktemp)"
# Write the completed PR template to "$release_body" before the next command.
gh pr create --draft --title "chore(release): X.Y.Z" --body-file "$release_body"
```

Prepare the body from `.github/PULL_REQUEST_TEMPLATE.md`. Mark the draft ready
when reviewable before merging; omit `--draft` only if the user requests it.

Wait for green CI (`gh pr checks <N> --watch`). Merge **squash** (the repo allows
squash only) — admin override is needed because of the solo-maintainer ruleset
(see `review-and-merge-prs`):

```bash
gh pr merge <N> --squash --admin
git fetch origin main
```

Tag the merge commit and push (this is what triggers publishing):

```bash
release_commit="$(gh pr view <N> --json mergeCommit --jq '.mergeCommit.oid')"
git tag -a vX.Y.Z "$release_commit" -m "skeino X.Y.Z"
git push origin vX.Y.Z
```

Tag the confirmed release PR merge commit, not the release worktree's old HEAD.
Do not switch the main checkout or delete another agent's branch/worktree.
Keep branch cleanup separate from `gh pr merge`; `--delete-branch` can switch
the local checkout. Remove only the release worktree/branch you own when done.

## 6. Watch publish + verify PyPI

```bash
gh run list --workflow=publish.yml --limit 1          # find the run for the tag
gh run watch <run-id> --interval 15 --exit-status
curl -s https://pypi.org/pypi/skeino/json | \
  python -c "import sys,json;d=json.load(sys.stdin);print(d['info']['version'])"
```

Confirm the latest version matches and both wheel + sdist are present.

## 7. Check the GitHub Release

`publish.yml`'s `github-release` job creates the GitHub *Release* page for the
tag once PyPI publishing succeeds, using the tag's `CHANGELOG.md` section as the
notes. Confirm it exists (`gh release view vX.Y.Z`). To create or refresh the
page for an already-published tag (e.g. a backfill), run the workflow manually —
it skips build/publish and does not touch PyPI:

```bash
gh workflow run publish.yml -f tag=vX.Y.Z
```

## 8. Sync the consumer skill in the marketplace

skeino has a **consumer-facing skill** in the `ranjitjana027/skills` marketplace
(`skills/skeino/SKILL.md`, plugin `skeino` in `.claude-plugin/marketplace.json`)
that documents the public surface for agents helping users *use* skeino. If this
release changed anything user-visible — settings, endpoints, install/extras,
defaults, or scope — update that skill so it doesn't drift.

```bash
marketplace_dir="$(mktemp -d)"
gh repo clone ranjitjana027/skills "$marketplace_dir/skills"
cd "$marketplace_dir/skills"
# Update on the open skeino-skill PR branch if one exists, else branch off main:
git checkout add-skeino-skill 2>/dev/null || git checkout -b chore/skeino-vX.Y.Z main
# edit skills/skeino/SKILL.md to match this release (settings table, endpoints,
# install extras, the "Targets skeino X.Y.Z+" note, v1 scope/gotchas), then:
python3 -c "import json;json.load(open('.claude-plugin/marketplace.json'))"  # validate
git commit -am "Update skeino skill for vX.Y.Z" && git push
```

Open/refresh the PR (or comment on the existing one) so the marketplace stays in
lockstep with the released surface. Cross-check against `README.md`,
`docs/concepts/configuration.md`, and `docs/concepts/persistence.md`.
