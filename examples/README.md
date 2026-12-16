# Examples

Runnable programs demonstrating `github.com/kosmera/ratelimit`. Each is a
standalone `package main` under this directory, part of the module's own
`go.mod` (no extra dependencies needed) — run it with `go run` from the
repository root.

| Example | What it shows |
| --- | --- |
| [`basic`](basic) | The `Allow` / `Decision` API directly, no HTTP: allow, reject, `RetryAfter`, recovery, per-key isolation. |
| [`http-middleware`](http-middleware) | Dropping `ratelimit.Middleware` into a plain `net/http` server keyed by client IP. |
| [`custom-key`](custom-key) | Writing your own key function (a validated API key with an IP fallback) and running separate limiters per route. |

## Running

```sh
go run ./examples/basic
```

`http-middleware` and `custom-key` both listen on `:8080`, so run only one
at a time — stop the previous server (Ctrl-C) before starting the other.

```sh
# in one terminal:
go run ./examples/http-middleware
# in another:
curl -i http://localhost:8080/hello
```

```sh
# in one terminal:
go run ./examples/custom-key
# in another:
curl -i http://localhost:8080/public
curl -i -H 'X-API-Key: demo-key-1' http://localhost:8080/public
```

## Benchmarks

The library's benchmarks live alongside the tests, in
[`ratelimit_bench_test.go`](../ratelimit_bench_test.go), not under this
directory. They need to live in-package because they poke the limiter's
unexported `now` field to fake the clock — an external `_test` package or
a file under `examples/` couldn't do that. Run them with:

```sh
go test -bench=. -benchmem -run=^$ ./...
```

See the [Benchmarks section of the main README](../README.md#benchmarks)
for sample output and what each one measures.
