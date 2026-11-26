#!/usr/bin/env bash
# Import a pristine snapshot of upstream libzmq into tests/libzmq.
#
# The snapshot is never edited by hand: re-run this script to refresh it or to
# move to another upstream version. What is imported:
#
#   tests/      the functional test suite (runs against the C API, so it can
#               be linked against the Go-built libzmq.so)
#   include/    zmq.h, the ABI contract shared by the tests and capi/
#   external/   the Unity test framework used by the tests
#   src/        C++ sources: a few are compiled into test_security_curve, the
#               rest is the reference that the port in internal/ mirrors file by file
#   unittests/  white-box C++ unit tests (not runnable against Go; kept as the
#               reference for the Go unit tests to be written)
#
# It also imports, into tests/libzmq-fuzz-corpora, the seed corpora of the
# fuzzer tests (a separate upstream repository, pinned to a commit). Without
# them the fuzzer tests skip themselves.
#
# Usage: tools/import-libzmq.sh [git-ref]      (default: v4.3.5)
set -euo pipefail

ref="${1:-v4.3.5}"
url="https://github.com/zeromq/libzmq.git"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")/../tests" && pwd)"
dest="$here/libzmq"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

git -c advice.detachedHead=false clone --quiet --depth 1 --branch "$ref" "$url" "$tmp/libzmq"
commit="$(git -C "$tmp/libzmq" rev-parse HEAD)"

rm -rf "$dest"
mkdir -p "$dest"
for item in tests unittests include external src LICENSE AUTHORS; do
    cp -a "$tmp/libzmq/$item" "$dest/$item"
done

cat > "$dest/UPSTREAM" <<EOF
Pristine snapshot of $url
ref:    $ref
commit: $commit
Imported by tools/import-libzmq.sh. Do not edit; licensed MPL-2.0 (see LICENSE).
EOF

echo "imported libzmq $ref ($commit) into $dest"

corpora_url="https://github.com/zeromq/libzmq-fuzz-corpora.git"
corpora_commit="ce5f5a7411c92764f77a61312c2a4218e741f509"
corpora_dest="$here/libzmq-fuzz-corpora"

git clone --quiet "$corpora_url" "$tmp/corpora"
git -C "$tmp/corpora" -c advice.detachedHead=false checkout --quiet "$corpora_commit"
rm -rf "$corpora_dest"
mkdir -p "$corpora_dest"
cp -a "$tmp/corpora/." "$corpora_dest/"
rm -rf "$corpora_dest/.git"

cat > "$corpora_dest/UPSTREAM" <<EOF
Pristine snapshot of $corpora_url
commit: $corpora_commit
Seed corpora replayed by the upstream fuzzer tests (test_*_fuzzer).
Imported by tools/import-libzmq.sh. Do not edit.
EOF

echo "imported fuzz corpora $corpora_commit into $corpora_dest"
