# Contributing

Bug reports, feature requests and design discussion are welcome through
[GitHub Issues](https://github.com/groovemap-music/discogs-sql-loader/issues). Report a
suspected vulnerability privately, as [SECURITY.md](SECURITY.md) describes, never in a public
issue.

External code, documentation and other copyrighted contributions are currently paused.
Please do not submit patches or pull requests. The project intends to preserve the ability
to offer optional alternative license terms, which requires sufficient relicensing rights
from every contributor. No relicensing-capable contributor license agreement has yet been
approved, so maintainers cannot accept or merge external contributions. Discussion does not
imply assignment or licensing of a contributor's work to the project.

## Set up and check a change

The notes below are for maintainers and for anyone building the loader locally. Install
[mise](https://mise.jdx.dev/), then run:

```sh
mise install
just setup
just check
```

`just setup` fetches the verified publication-hygiene script and syncs the locked development
dependencies. `just check` is the gate CI runs: formatting, lint, contract pins, the public-docs
check, the publication-hygiene check, types, tests with coverage, a secret scan, the build, the
install check, the license check and the release bump preview. It needs no RabbitMQ or
PostgreSQL. Run it before proposing a change and keep it green.

## Conventions

- Write commit messages as [Conventional Commits](https://www.conventionalcommits.org/)
  (`fix(startup): ...`, `feat: ...`). Commitizen reads them to bump the version and write the
  [CHANGELOG](CHANGELOG.md), so do not edit the changelog by hand.
- Keep the public docs free of private host names, tracker ids and private repository names.
  `just docs-check` enforces it.
- Agent-specific and repository rules (pinned contracts, no credentials in logs, where delivery
  fixes belong) are in [AGENTS.md](AGENTS.md).
- Publishing, tagging and releasing need maintainer approval.
