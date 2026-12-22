#!/usr/bin/env bash
set -euo pipefail

taskfile="$(cd "$(dirname "$0")/../.." && pwd)/taskfile"
work="$(mktemp -d "${TMPDIR:-/tmp}/go-repository-bun-fmt.XXXXXXXX")"
trap 'rm -rf "$work"' EXIT

# Simulate a Go launcher without a matching gofmt beside it.
mkdir "$work/bin"
ln -s "$(command -v go)" "$work/bin/go"
export PATH="$work/bin:$PATH"
cd "$work"

printf 'package sample\n\nvar Value=1\n' > sample.go
"$taskfile" go:fmt
grep -Fxq 'var Value = 1' sample.go
"$taskfile" go:fmt:check

# A parse error writes to stderr and leaves the list of unformatted files empty.
printf 'package sample\n\nfunc broken(\n' > sample.go
if "$taskfile" go:fmt:check > check.log 2>&1; then
    echo "go:fmt:check accepted invalid Go source" >&2
    exit 1
fi
grep -Fq 'sample.go:' check.log
