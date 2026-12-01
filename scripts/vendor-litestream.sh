#!/bin/sh
# Rebuild internal/litestream/ from an upstream litestream tag and the patch files
# in internal/litestream/patches/. The copy changes only through this script, so
# every change of litestream code is a patch file with a record.
#
#   scripts/vendor-litestream.sh <tag> [<path of a litestream clone>]
#   scripts/vendor-litestream.sh --check <tag> [<path of a litestream clone>]
#
# Without a clone path, the script clones upstream at the tag. With --check, it
# builds the same tree and fails when that tree differs from the copy on disk.
#
# The script works in a temporary folder and replaces the copy only after every
# stage succeeds, so a patch that does not apply leaves the copy as it was. It uses
# only POSIX sh, git, sed, find, diff and the POSIX file tools.
set -eu

UPSTREAM_URL=https://github.com/benbjohnson/litestream
OLD_IMPORT=github.com/benbjohnson/litestream
NEW_IMPORT=github.com/atmin/s3lite/internal/litestream

usage() {
	echo "usage: $0 [--check] <tag> [<path of a litestream clone>]" >&2
	exit 2
}

check=
if [ "${1:-}" = --check ]; then
	check=1
	shift
fi
[ $# -ge 1 ] && [ $# -le 2 ] || usage
tag=$1
clone=
if [ $# -eq 2 ]; then
	# Resolve the clone path before the cd below, so a relative path works.
	clone=$(cd "$2" && pwd)
fi

# A GIT_DIR from the caller would point every git command below at another repo.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE

cd "$(dirname "$0")/.."
root=$(pwd)
dest=internal/litestream

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM

if [ -z "$clone" ]; then
	git -c advice.detachedHead=false clone --quiet --depth 1 --branch "$tag" "$UPSTREAM_URL" "$tmp/src"
	clone=$tmp/src
fi
commit=$(git -C "$clone" rev-parse --verify --quiet "$tag^{commit}") || {
	echo "$0: the tag $tag does not exist in $clone" >&2
	exit 1
}

# 1. Export the four packages at the tag: the root package, s3, file and internal.
out=$tmp/out
mkdir "$out"
roots=$(git -C "$clone" ls-tree --name-only "$commit" | grep '\.go$')
notice=
if git -C "$clone" cat-file -e "$commit:NOTICE" 2>/dev/null; then
	notice=NOTICE
fi
# $roots and $notice hold plain file names, so word splitting is intended. The
# archive goes to a file first: in a pipe, a failure of git archive would reach
# tar as an empty archive, which tar accepts.
# shellcheck disable=SC2086
git -C "$clone" archive --format=tar -o "$tmp/src.tar" "$commit" -- LICENSE $notice $roots s3 file internal
(cd "$out" && tar -xf "$tmp/src.tar")

# Leave out the upstream tests, the test helpers, and the files that need the build
# tag vfs. The VFS needs CGO, and s3lite builds with CGO off.
find "$out" -name '*_test.go' -exec rm -f {} +
rm -rf "$out/internal/testingutil"
find "$out" -name '*.go' -exec grep -lE '^//go:build(.*[^!a-z0-9_])?vfs([^a-z0-9_]|$)' {} + |
	while IFS= read -r f; do rm -f "$f"; done

# 2. Rewrite the import path. sed writes to a new file, because the in-place flag
# differs between the sed of macOS and GNU sed.
find "$out" -name '*.go' | while IFS= read -r f; do
	sed "s#\"$OLD_IMPORT#\"$NEW_IMPORT#g" "$f" >"$f.new"
	mv "$f.new" "$f"
done

# 3. Apply each patch file in order, and stop at the first one that does not apply.
for p in "$dest"/patches/*.patch; do
	[ -e "$p" ] || continue
	if ! (cd "$out" && git apply "$root/$p"); then
		echo "$0: $p does not apply to litestream $tag" >&2
		exit 1
	fi
done

# 4. Add the notice to every Go file. The blank line keeps the notice out of the
# package documentation. A patch file adds its ledger test as ledger_<n>_test.go,
# which s3lite wrote, so that file gets a notice that says so.
find "$out" -name '*.go' | while IFS= read -r f; do
	case ${f##*/} in
	ledger_*_test.go) notice_line="// Written by s3lite as a ledger test of its copy of litestream $tag: see internal/litestream/patches/." ;;
	*) notice_line="// From litestream $tag, changed by s3lite: see internal/litestream/UPSTREAM." ;;
	esac
	{
		printf '%s\n\n' "$notice_line"
		cat "$f"
	} >"$f.new"
	mv "$f.new" "$f"
done

# 5. Record where the copy comes from.
printf 'address: %s\ntag: %s\ncommit: %s\n' "$UPSTREAM_URL" "$tag" "$commit" >"$out/UPSTREAM"

# The patch files are inputs, not output: carry them into the new tree as they are.
mkdir "$out/patches"
if [ -d "$dest/patches" ]; then
	cp -R "$dest/patches/." "$out/patches/"
fi

if [ -n "$check" ]; then
	if ! diff -r "$out" "$dest"; then
		echo "$0: $dest differs from litestream $tag with the patch files" >&2
		exit 1
	fi
	exit 0
fi

# 6. Replace the copy. The new tree is staged next to the copy first, so the copy
# is gone only for the time of one rename.
rm -rf "$dest.new"
cp -R "$out" "$dest.new"
rm -rf "$dest"
mv "$dest.new" "$dest"
