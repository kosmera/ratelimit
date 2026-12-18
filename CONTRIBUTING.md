# Contributing

Thanks for considering a contribution. This is a small library — a core
`ratelimit` package plus an optional `ratelimit/prometheus` subpackage — so
the bar is: keep it simple, keep the core package dependency-free, and back
behavioral changes with tests.

## Getting set up

You need Go 1.26 or later (see `go.mod`). There's no other tooling —
no Makefile, no external linter config, nothing to install beyond the Go
toolchain itself.

```sh
git clone https://github.com/kosmera/ratelimit
cd ratelimit
go build ./...
go test ./...
```

## Before opening a PR

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs these
checks on every push to `main` and every pull request, plus a tidiness
check on `go.mod`/`go.sum` and cross-compilation for 32-bit and other
architectures. Run them locally first, in order:

```sh
gofmt -l .          # should print nothing; if it does, run `gofmt -w .`
go vet ./...
go test ./...
go test -race ./...
```

If your change affects performance (the eviction sampling, the shard
count, the binary search / compaction in `Allow`, etc.), also run the
benchmarks before and after your change and include the numbers in the PR
description:

```sh
go test -bench=. -benchmem -run=^$ ./...
```

## Guidelines

- **No new dependencies in the core `ratelimit` package.** It only uses the
  standard library — keep it that way, it's a large part of why people pick
  it up. The one deliberate exception is the optional
  `ratelimit/prometheus` subpackage, which depends on
  `prometheus/client_golang`; because this repo is a single module, that
  dependency's own Go version requirement sets the floor for the whole
  module (see `go.mod`), even for code that never imports
  `ratelimit/prometheus`. Don't add a second such subpackage without
  raising it first — each one raises that same shared floor.
- **Match the existing style.** No abstractions introduced
  "for later." Every exported declaration has a doc comment
  (it's what pkg.go.dev shows); keep it that way for anything you add.
- **Test behavior, not implementation.** `ratelimit_test.go` uses a fake
  clock (`l.now`) instead of real `time.Sleep` so tests are deterministic
  and fast — follow that pattern for new tests. Add a benchmark in
  `ratelimit_bench_test.go` if you're adding or changing a hot path.
- **Keep `Allow` safe for concurrent use.** Any change to `RateLimiter`,
  `shard`, or `entry` needs to preserve thread-safety; `TestRateLimiter_ConcurrentAccess`
  and `-race` are there to catch regressions, but think it through — a race
  detector only catches races it happens to trigger.
- **Describe the behavior change, not just the code change**, in your PR
  description: what was true before, what's true after, and why.

## Reporting bugs

Open a GitHub issue with:

- The Go version and OS/arch you're running (`go version`).
- A minimal reproduction — ideally a failing test, but a short code
  snippet is fine too.
- What you expected vs. what happened.

## Examples

If you add a new exported capability, consider adding or updating an
example under [`examples/`](examples) so it stays a reliable reference for
how the library is meant to be used, not just the test suite.

## License

By contributing, you agree that your contributions will be licensed under
the project's [MIT License](LICENSE).
