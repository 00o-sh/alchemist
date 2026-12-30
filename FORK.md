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
- **Names:** package, plugin and application identifiers stay the original's.
  What changed since the fork is under "Unreleased" in
  [CHANGELOG.md](CHANGELOG.md).
