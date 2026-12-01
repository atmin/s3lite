Each patch file here is one change of the copy of litestream, in the format of `git diff` with paths relative to `internal/litestream/`, and it adds the ledger test of that change.
`scripts/vendor-litestream.sh` applies the patch files in the order of their numbers, and stops at the first one that does not apply.
