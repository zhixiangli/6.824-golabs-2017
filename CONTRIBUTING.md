# Contributing to `6.824-golabs-2017`

Thank you for helping improve this study hub.

## Starter Labs & Branch Rules

`master` keeps the unmodified MIT 6.824 Spring 2017 starter files (`Makefile` and `src/`) so learners can practice against the original problems, while `solution` preserves the completed 4-lab reference solutions.

- **Do not** modify `Makefile` or `src/` on `master`, or commit lab solutions to `master`.
- **Do not** open pull requests adding lab solutions (for either `6.824` or `6.5840`) or pasting solution code into `docs/`, issues, discussions, or pull request descriptions.
- Keep `docs/` and `cmd/` free of lab solutions and follow the [MIT 6.5840 / 6.824 collaboration policy](https://pdos.csail.mit.edu/6.824/general.html).

Pull requests that edit the starter files on `master` or submit lab solutions will be closed without merging.

## What Is Welcome

- Original study notes and architecture summaries.
- Raft, KVRaft, and ShardKV invariant checklists (citing paper sections, not solution code).
- Debugging checklists and notes on common failure modes.
- Standalone Go debugging tools (such as log formatters or stress-test runners) with unit tests.
- Paper reading notes, curriculum mapping corrections, and broken-link fixes.

## Local Checks

1. Install Go `1.24` or later (with a C compiler available for `-race`).
2. Run formatting and checks before opening a pull request:

```bash
gofmt -l doc.go cmd
go vet . ./cmd/...
go test -race . ./cmd/...
```

Ensure `gofmt -l doc.go cmd` prints no filenames. Commands are scoped to `. ./cmd/...` because `src/` retains the unmodified legacy GOPATH-style starter code.

## Pull Request & Commit Conventions

- Keep pull requests small and focused on one topic.
- Use Conventional Commits prefixes (`docs:`, `feat:`, `fix:`, `ci:`, `chore:`).
- Submit only original work that you have the right to contribute under the repository's [Apache-2.0](LICENSE) license (see [NOTICE](NOTICE) for licensing scope).
