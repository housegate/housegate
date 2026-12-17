#!/usr/bin/env bash
# Fail when a change drops a storage-integrity package root from
# tools/importrule/si_packages.txt. The list only grows: without the root its
# packages would leave the core-to-SI import rule (tools/importrule/main.go), and
# a core file could then import them unnoticed.
#
# Usage: scripts/check-si-packages.sh <base-sha>
set -euo pipefail

if [ "$#" -ne 1 ] || [ -z "$1" ]; then
  echo "usage: $0 <base-sha>" >&2
  exit 2
fi
base="$1"
si_packages="tools/importrule/si_packages.txt"

cd "$(git rev-parse --show-toplevel)"

# A CI checkout is shallow and does not hold the base commit. A clone that
# already holds it is left alone, so that the depth-1 fetch cannot cut a
# developer's history short.
if ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  git fetch --quiet --depth=1 origin "$base"
fi

# One entry per line, without surrounding white space or blank lines, as the
# import rule reads the file.
entries() {
  sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e '/^$/d' | LC_ALL=C sort -u
}

if [ ! -f "$si_packages" ]; then
  echo "error: ${si_packages} is missing" >&2
  exit 1
fi
before="$(git show "${base}:${si_packages}" | entries)"
removed="$(LC_ALL=C comm -23 <(echo "$before") <(entries < "$si_packages"))"
if [ -n "$removed" ]; then
  echo "error: ${si_packages} no longer lists roots that it listed at ${base}:" >&2
  sed 's/^/  /' <<< "$removed" >&2
  echo "The list of storage-integrity roots only grows. Removing a root takes its packages out of the import rule." >&2
  exit 1
fi
echo "ok: ${si_packages} lists every root that it listed at ${base}"
