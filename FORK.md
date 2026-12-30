# About this fork

`00o-sh/alchemist` is a maintained fork of
[bybrooklyn/alchemist](https://github.com/bybrooklyn/alchemist). It follows the
[unabandoned principles](https://github.com/unabandoned/.github/blob/main/CLAUDE.md):
keep the whole dependency tree patched, fix forward instead of pinning, and
merge only on green checks.

- **Dependencies:** Renovate with the shared
  [preset](https://github.com/unabandoned/renovate-config).
- **Pull requests:** squash-merged; the title is a Conventional Commit.
  `ci / passed` and `codeql / analyze` have to pass.
- **Publishing:** the original project's Docker, Nightly and Release workflows
  publish under `bybrooklyn/alchemist`, so here they skip themselves.
- **Image:** `ghcr.io/00o-sh/alchemist`, built from
  [Dockerfile.fork](Dockerfile.fork) on every change to `master`, following
  [home-operations/containers](https://github.com/home-operations/containers).
  Pin `rolling` by digest. It runs as 65534 with everything it stores in
  `/config`. Run it as the owner of your media with `--user <uid>:<gid>`, and
  let it use the GPU with
  `--device /dev/dri --group-add "$(stat -c %g /dev/dri/renderD128)"`. There is
  no PUID/PGID. Temporary conversion uploads and logs are in `/config` too.
- **`whytho/` is removed.** It is a separate experimental project that the app
  does not use, and `.gitignore` says it is kept outside this repository. When
  an update from the original brings changes to it, leave them out.
- **Names:** package, plugin and application identifiers stay the original's.
  What changed since the fork is under "Unreleased" in
  [CHANGELOG.md](CHANGELOG.md).
