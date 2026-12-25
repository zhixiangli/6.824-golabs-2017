# Contributing to `6.824-golabs-2017`

Thank you for helping improve this study hub.

## No Lab Solutions or MIT Starter Code

To respect the [MIT 6.5840 / 6.824 collaboration policy](https://pdos.csail.mit.edu/6.824/general.html), this repository is **strictly solution-free**.

- **Do not** open pull requests containing full or partial lab solutions, whether from Spring 2017 (`6.824`) or any other offering (`6.5840`).
- **Do not** commit MIT starter files, test harnesses, `src/` lab directories, or submission scripts copied from the course repository.
- **Do not** paste lab solution code into issues, discussions, or pull request descriptions.

Pull requests that include lab solutions or starter courseware will be closed without merging.

## What Is Welcome

- Original study notes and architecture summaries.
- Raft, KVRaft, and ShardKV invariant checklists (citing paper sections, not solution code).
- Debugging checklists and notes on common failure modes.
- Standalone, solution-free Go debugging tools (such as log formatters or stress-test runners) with unit tests.
- Paper reading notes, curriculum mapping corrections, and broken-link fixes.

## Local Checks

1. Install Go `1.24` or later (with a C compiler available for `-race`).
2. Run formatting and checks before opening a pull request:

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

Ensure `gofmt -l .` prints no filenames.

## Pull Request & Commit Conventions

- Keep pull requests small and focused on one topic.
- Use Conventional Commits prefixes (`docs:`, `feat:`, `fix:`, `ci:`, `chore:`).
- Submit only original work that you have the right to contribute under the repository's [Apache-2.0](LICENSE) license (see [NOTICE](NOTICE) for licensing scope).
