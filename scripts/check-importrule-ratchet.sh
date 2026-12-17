#!/usr/bin/env bash
# Fail when a pull request loosens the core-to-SI import rule through its two
# data files (see tools/importrule/main.go):
#
#   - tools/importrule/allowlist.txt names the core files that still import a
#     storage-integrity package. It only shrinks: a line may be removed, never
#     added.
#   - tools/importrule/si_packages.txt names the storage-integrity package
#     roots. It only grows: dropping a root would take its packages out of the
#     rule, and a core file could then import them unnoticed.
#
# `bazel run //tools/importrule` checks the lists against the tree; this
# script checks them against the pull request's base.
#
# Usage: scripts/check-importrule-ratchet.sh <base-sha>
set -euo pipefail

if [ "$#" -ne 1 ] || [ -z "$1" ]; then
  echo "usage: $0 <base-sha>" >&2
  exit 2
fi
base="$1"
allowlist="tools/importrule/allowlist.txt"
si_packages="tools/importrule/si_packages.txt"

cd "$(git rev-parse --show-toplevel)"

# A CI checkout is shallow and does not hold the base commit. A clone that
# already holds it is left alone, so that the depth-1 fetch cannot cut a
# developer's history short.
if ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  git fetch --quiet --depth=1 origin "$base"
fi

# One entry per line, without surrounding white space or blank lines, as the
# import rule reads the files.
entries() {
  sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e '/^$/d' | LC_ALL=C sort -u
}

failed=0

# The rule exists at the base when the base has the list of SI roots. Before
# that, on the change that introduces the rule, there is nothing to compare.
rule_at_base=false
if git cat-file -e "${base}:${si_packages}" 2>/dev/null; then
  rule_at_base=true
fi

# The base's allowlist. Once the rule exists, a missing allowlist is an empty
# one, as the tool reads it: after the last line is removed and the file is
# deleted, a later change must not bring it back with new lines.
base_allowlist() {
  if git cat-file -e "${base}:${allowlist}" 2>/dev/null; then
    git show "${base}:${allowlist}"
  fi
}

# The allowlist only shrinks.
if [ "$rule_at_base" = false ] && ! git cat-file -e "${base}:${allowlist}" 2>/dev/null; then
  echo "ok: the import rule does not exist at ${base}; nothing to compare"
elif [ ! -f "$allowlist" ]; then
  echo "ok: ${allowlist} is gone; nothing was added"
else
  added="$(
    LC_ALL=C comm -13 \
      <(base_allowlist | entries) \
      <(entries < "$allowlist")
  )"
  if [ -n "$added" ]; then
    echo "error: ${allowlist} lists files that it did not list at ${base}:" >&2
    while IFS= read -r path; do
      printf '  %s\n' "$path"
    done <<< "$added" >&2
    echo "The allowlist only shrinks. Keep the storage-integrity import out of core instead: let core own a port that the SI package implements." >&2
    failed=1
  else
    echo "ok: ${allowlist} lists no file that it did not list at ${base}"
  fi
fi

# The list of SI package roots only grows.
if [ "$rule_at_base" = false ]; then
  echo "ok: ${si_packages} does not exist at ${base}; nothing to compare"
else
  removed="$(
    LC_ALL=C comm -23 \
      <(git show "${base}:${si_packages}" | entries) \
      <(if [ -f "$si_packages" ]; then entries < "$si_packages"; fi)
  )"
  if [ -n "$removed" ]; then
    echo "error: ${si_packages} no longer lists roots that it listed at ${base}:" >&2
    while IFS= read -r root; do
      printf '  %s\n' "$root"
    done <<< "$removed" >&2
    echo "The list of storage-integrity roots only grows. Removing a root takes its packages out of the import rule." >&2
    failed=1
  else
    echo "ok: ${si_packages} lists every root that it listed at ${base}"
  fi
fi

exit "$failed"
