#!/bin/sh
# The modules of src as .cancho-vcs stores. With --check nothing is changed: it fails if a fresh publish gives other bytes.
set -eu
cd "$(dirname "$0")/.."
fresh="$(mktemp -d)"
trap 'rm -rf "$fresh"' EXIT
cp -R src "$fresh/src"
(cd "$fresh" && cancho vcs publish --std --store .cancho-vcs --dir src >/dev/null)
if [ "${1:-}" = "--check" ]; then
    diff -r "$fresh/.cancho-vcs" .cancho-vcs
    echo "the stores are what src publishes"
else
    rm -rf .cancho-vcs
    cp -R "$fresh/.cancho-vcs" .cancho-vcs
fi
