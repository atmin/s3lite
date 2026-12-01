# The copy of litestream

s3lite holds its own copy of the litestream packages that it uses, in
`internal/litestream/`. The copy is an upstream release tag with a few patches. A
build of s3lite needs nothing else: the copy is a part of the module
`github.com/atmin/s3lite`, and it depends on no litestream module.

## What the copy holds

- The four packages that s3lite uses: the root package of litestream, and its `s3`,
  `file` and `internal` packages, at the import path
  `github.com/atmin/s3lite/internal/litestream`.
- Each Go file of those packages that is not a test. The files that need the build tag
  `vfs` stay out, because the VFS of litestream needs CGO.
- `LICENSE`, the Apache 2.0 license of litestream. A `NOTICE` file joins it when
  upstream has one.
- `UPSTREAM`: the address of upstream, the tag and its commit.
- `patches/`: the patch files, one for each row of the ledger below.
- The ledger tests, which the patch files add.

Every Go file of the copy starts with a notice line that names the tag. On a file from
upstream, the notice says that s3lite changed the file. On a ledger test, it says that
s3lite wrote the file. The header comments of the upstream files stay in place.

The copy changes only through `scripts/vendor-litestream.sh`:

```sh
scripts/vendor-litestream.sh <tag> [<path of a litestream clone>]          # rebuild the copy
scripts/vendor-litestream.sh --check <tag> [<path of a litestream clone>]  # compare it
```

The script exports the files at the tag with `git archive`, rewrites the import path,
applies the patch files in the order of their numbers, adds the notices, and writes
`LICENSE` and `UPSTREAM`. It works in a temporary folder, and it replaces the copy only
when every stage succeeds. So a patch file that does not apply leaves the copy as it
was. Without a clone path, the script clones upstream at the tag. With `--check`, it
fails when the copy on disk differs from the tree that it builds, so a hand edit of the
copy fails the check.

CI runs the check on every push to `master` and every pull request against `master`,
in the job `litestream-copy` of `.github/workflows/ci.yml`. The job clones upstream with
its tags, and fails when the tag in `UPSTREAM` no longer names the commit in `UPSTREAM`.
Then it runs the script with `--check` and that tag.

## The ledger

Each row is one patch file in `internal/litestream/patches/`, and one ledger test that
the patch file adds. A patch file holds the change of the code and its ledger test, in
the format of `git diff`, with paths relative to `internal/litestream/`.

| # | patch file | ledger test | why s3lite needs it |
| --- | --- | --- | --- |
| 1 | `0001-ltx-timestamp.patch` | `TestLedger1_WriteLTXFile_LTXTimestamp`, in `file/` and in `s3/` | Every backend records the timestamp of the LTX header as object metadata, and reads it by a peek into the upload stream. A body that encrypts the bytes cannot be peeked. The patch adds the optional interface `litestream.LTXTimestamper`: a body that implements it supplies the timestamp, and the backend uploads the body unchanged. Client-side encryption (`encryptclient.go`) depends on it. |
| 2 | `0002-snapshot-reader.patch` | `TestLedger2_SnapshotReaderSurvivesDBClose` | `DB.snapshotReader` read pages off `db.f` from a goroutine that outlives its caller, in practice a compaction upload. `DB.Close` sets `db.f` to nil, so a snapshot that was still streaming raced that write and failed with `read database page N: invalid argument`. s3lite starts such a snapshot at each `Open`, and a prompt `Close` overlaps it. The patch gives the snapshot reader its own handle on the database file, as it already had for the WAL. |
| 3 | `0003-restore-progress.patch` | `TestLedger3_RestoreOnProgress`, `TestLedger3_RestoreOnProgressReportsPlanFirst`, `TestLedger3_RestoreOnProgressStartsAgainOnRetry` | `Replica.Restore` reports only success or failure, so a caller cannot tell a slow restore from a stalled one. The patch adds `RestoreOptions.OnProgress`, which reports `(0, total)` when the plan is known, then the running count of bytes after each read. A restore whose plan loses a file to a compaction starts again with a new plan, and the callback then reports `(0, total)` of the new plan. `Config.OnRestoreProgress` depends on it. |
| 4 | `0004-shutdown-order.patch` | `TestLedger4_StoreCloseBoundedWhileDBStartStalls` | Upstream `v0.5.18` makes `Store.Close` stop its monitors before it closes the databases. The start of a database holds the lock of the database while it lists the replica, and a monitor that waits for that lock does not see the end of the store context. Only `DB.Close` ends the listing, so against a replica that does not answer, `Close` waits without bound. That breaks the bound of `ShutdownSyncTimeout` (`INVARIANTS.md` § 4). The patch restores the order of `v0.5.16`: databases first, then monitors. |

Patch 1 changes nothing for a body that does not implement the interface: such a body
takes the peek path as before. The callers inside litestream pass an `*os.File`, an
`io.PipeReader` or the snapshot reader, and none of them implement it.

Patches 2 and 4 work together. Upstream stops the monitors first so that no
snapshot reads the file handle of a closed database. Patch 2 gives the snapshot reader
its own handles, so patch 4 can close the databases first without that race. Patch 2
does not touch `store.go`, and patch 4 does not touch `db.go`.

Run the ledger tests:

```sh
go test -race -count=1 -run TestLedger ./internal/litestream/...
```

## One copy in a program

litestream registers its Prometheus metrics in the global registry when its packages
start. A program that imports both the copy in s3lite and the module
`github.com/benbjohnson/litestream` registers each metric twice, and panics at start. So
a program that uses s3lite cannot also import litestream.

## Move to a new upstream tag

1. Run `scripts/vendor-litestream.sh <new tag>`.
2. If a patch file does not apply, the script names it and changes nothing. Port that
   patch file by the steps below, and run the script again.
3. For each module that the copy imports, require at least the version in `go.mod` of
   upstream at the new tag, with `go get <module>@<version>`. Then run `go mod tidy`.
4. Run `scripts/vendor-litestream.sh --check <new tag>`, the ledger tests and the full
   checks of `CONTRIBUTING.md`.
5. Commit the copy, the patch files, `go.mod` and `go.sum` together.

Port a patch file that does not apply:

1. Move that patch file and every later one out of `patches/`, and run the script. The
   copy now holds the earlier patches.
2. Make a work tree of the copy without the notice lines, which are the first two lines
   of each Go file:

   ```sh
   mkdir /tmp/port && cp -R internal/litestream/. /tmp/port/ && cd /tmp/port
   rm -rf patches UPSTREAM
   find . -name '*.go' | while IFS= read -r f; do sed '1,2d' "$f" >"$f.new" && mv "$f.new" "$f"; done
   git init -q && git add -A && git commit -qm base
   ```

3. Apply the old patch file with `git apply --reject`. Resolve each rejected hunk to the
   same behaviour on the new base, and delete the `.rej` files.
4. Write the new patch file: `git add -A && git diff --cached > <repo>/internal/litestream/patches/<name>`.
5. Move the later patch files back, and run the script.

A patch file that needs a change of its behaviour on the new base is a decision, not a
port. Record it in its ledger row.

## Add a patch

1. Make a work tree of the copy without the notice lines, as in the port above.
2. Write the ledger test first, as `ledger_<n>_test.go` in the package that it tests,
   with fixtures of its own. It imports only the copy, the standard library and modules
   that s3lite already requires. A test in the root package cannot import `file`,
   because that makes an import cycle.
3. Write the change. Write the patch file with
   `git add -A && git diff --cached > <repo>/internal/litestream/patches/000<n>-<slug>.patch`,
   so the patch file holds the new test file too.
4. Run the script, and add a row to the ledger.

## Drop a patch

When an upstream release holds the change of a patch, delete its patch file and its
ledger row, and move to that tag. The ledger test leaves with the patch file. Then
remove the notes that depend on the patch:

- row 1: the encryption notes in `README.md` and `INVARIANTS.md` § 11, and the comment
  on `LTXTimestamper` in `encryptclient.go` and `encrypt.go`;
- row 2: drop it only together with row 4, or only when upstream gives the snapshot
  reader its own handles, because row 4 relies on it;
- row 3: the note on `Config.OnRestoreProgress` in `s3lite.go` and in `README.md`.
