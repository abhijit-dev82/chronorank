# Contributing to chronorank

Use a GitHub issue to report unexpected behavior or describe a use case. For a ranking bug, a small sequence of timestamped events, a query, and the expected entries make the result reproducible. Report security issues privately using the [security policy](SECURITY.md).

## Develop and test

Use the minimum Go version in [go.mod](go.mod) or later. From the repository root, `make check` runs formatting checks, vet, unit tests, and race detection. To format changes and run the checks individually, use the following commands.

```sh
go fmt ./...
go vet ./...
go test ./...
go test -race ./...
```

The gateway and the generated worker RPC bindings live in the separate `services` module. From the repository root, run `go -C services vet ./...` and `go -C services test -race ./...` for gateway changes.

Keep the library standard-library-only. For changes to ranking or retention, include an example that exercises the affected public API. `Config.Now` can hold time fixed and `Flush` makes writes visible before assertions.

For a change to a hot path, run benchmarks on the same machine before and after the change. Include the Go version, benchmark names, and results when opening the pull request.

```sh
go test -run='^$' -bench=. -benchmem -count=5 ./...
```

Describe the behavior change in the pull request, how you verified it, and any effect on callers. Update the [README](README.md) for public API changes and the [changelog](CHANGELOG.md) for user-visible changes.

## Release a Go module

1. Confirm the public API builds at `github.com/abhijit-dev82/chronorank/pkg/chronorank`. Run the recovery example tests from `examples/flowrank`.
2. Choose a semantic version with the Go `v` prefix, such as `v0.1.0` for an initial development release. For a stable API, use patch releases for compatible fixes, minor releases for compatible features, and major releases for incompatible changes. For v2 and above, include the major suffix in the module path and imports, for example `/v2`. [Go major version updates](https://go.dev/doc/modules/major-version)
3. Run `go mod tidy`, review the diff, and run the contributor checks above. Date the changelog entry and include it in the release commit.
4. Publish the release commit and tag it `vMAJOR.MINOR.PATCH`. Push that tag to the public repository. From a fresh module, run `go get github.com/abhijit-dev82/chronorank/pkg/chronorank@<tag>` to verify that consumers can resolve the public package. Corrections to a published version get a new tag. [Publishing Go modules](https://go.dev/doc/modules/publishing)
