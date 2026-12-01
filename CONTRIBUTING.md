# Contributing

Entry point for anyone — human or agent — working on s3lite. Read it first.

s3lite is a **library**: `github.com/atmin/s3lite` is the import path and the
public API is the root package, so source files do not move into
subdirectories for tidiness. [README.md](README.md) is the founding document —
*what* this is and *why*. [INVARIANTS.md](INVARIANTS.md) is the correctness
contract: numbered claims, each pinned by a named test. If code and docs
disagree, fix one of them in the same change — never leave the divergence
silently.

## Language

Go, CGO-free — the SQLite driver is pure Go, and that is load-bearing:
consumers ship s3lite in scratch containers and cross-compile without a C
toolchain. No dependency may reintroduce cgo.

## Layout

```
README.md      Founding document — thesis, API, guarantees, limitations
INVARIANTS.md  The correctness contract — numbered claims, each pinned by a test
*.go           The library, one package: the public API and Open (s3lite.go),
               the CAS lease (lease.go), replication (replica.go), client-side
               encryption (encrypt.go + encryptclient.go, the ReplicaClient
               decorator), the generation-fenced database/sql connector
               (stableconn.go), logging (logging.go)
cmd/s3lite/    The shell — the one binary. A REPL over Open, the returned
               *sql.DB and Close: packaging, not architecture, so its contracts
               (refresh cadence, transaction suppression, idle yield) live here
               and never leak into the library
internal/litestream/
               The copy of four litestream packages at an upstream tag, with
               the patch files in patches/. Only the script below changes it
scripts/       vendor-litestream.sh — rebuilds internal/litestream/ from an
               upstream tag and the patch files, or checks it with --check
docs/          testing.md — the suites, their gates, local Docker quirks.
               litestream-vendor.md — the copy of litestream, its patch
               ledger, and its move to a new upstream tag.
```

## Commit messages

[Conventional Commits](https://www.conventionalcommits.org/). Scope is optional
and reserved for what isn't the library itself — `litestream`, `deps`.

```
type: short imperative description

Optional body explaining why, not what.
```

**Types:** `feat` `fix` `refactor` `perf` `test` `ci` `chore` `docs` `revert` —
breaking change appends `!`. Subject lowercase, imperative, no trailing period;
em dash for a subtitle when a bare type isn't enough context. No trailers:
leave out `Co-Authored-By` and "Generated with" lines, also when an agent writes
the commit.

## Testing — correctness is the product

A database wrapper that loses a commit is worse than no wrapper:

- Every correctness change lands with the **numbered INVARIANTS.md claim** it
  upholds and the test that pins it. A claim with no test is not a claim.
- Cover the **golden path *and* the failure path**. Fencing, demotion
  mid-transaction, hard kill, and a wrong or absent key already have harnesses
  (`crash_test.go`, `chaos_test.go`, `encrypt_test.go`) — extend them rather
  than assert the happy case twice.
- The **chaos soak** is the end-to-end backstop and runs in the default suite,
  with a key and without.
- The **bucket format is the only compatibility surface.** Changing the
  encryption frame layout orphans every existing replica; corruption must
  always surface as a typed error, never as bytes. The frame layout is pinned
  against golden vectors ([docs/testing.md](docs/testing.md)) — a failing one
  means the on-disk format changed, never a stale vector to update.

Every change passes, in order — **format → vet → test**:

```
gofmt -l .                               # format
go vet ./...                             # vet
go test -race ./...                      # default suite — file:// replicas, no services
go test -tags=integration -race ./...    # + real MinIO via testcontainers (needs Docker)
```

`make fmt vet test test-integration` wraps all four. Both suites run in CI on
every push and pull request. CI also checks the copy of litestream: its job
`litestream-copy` clones upstream, checks that the tag in
`internal/litestream/UPSTREAM` still names the commit recorded there, and runs
`scripts/vendor-litestream.sh --check` with that tag.
Podman/Colima socket quirks and the allocation benchmarks (`make bench`) are in
[docs/testing.md](docs/testing.md).
