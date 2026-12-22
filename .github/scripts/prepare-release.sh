#!/usr/bin/env bash
# Moves the entries under "## Unreleased" in CHANGELOG.md to a new version section, and prints the version.
#
# Usage: prepare-release.sh [version]
#
# Without a version, the script gets the next version from the latest release tag and the kinds of the
# unreleased entries: "Removed" gives a major release, "Added", "Changed" or "Deprecated" give a minor
# release, and other kinds give a patch release.
set -euo pipefail

file=CHANGELOG.md
unreleased=$(awk '/^## /{ if (found) exit } $0 == "## Unreleased" { found = 1; next } found' "$file")
if ! grep -q '^- ' <<<"$unreleased"; then
  echo "error: $file has no entries under '## Unreleased'" >&2
  exit 1
fi

version=${1:-}
if [ -z "$version" ]; then
  latest=$(git describe --tags --abbrev=0 --match 'v*.*.*' --exclude '*-*')
  IFS=. read -r major minor patch <<<"${latest#v}"
  if grep -q '^### Removed' <<<"$unreleased"; then
    version="v$((major + 1)).0.0"
  elif grep -qE '^### (Added|Changed|Deprecated)' <<<"$unreleased"; then
    version="v$major.$((minor + 1)).0"
  else
    version="v$major.$minor.$((patch + 1))"
  fi
fi
version="v${version#v}"

if ! [[ $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "error: '$version' is not a version like v1.2.3" >&2
  exit 1
fi
if grep -qF "## [$version](" "$file"; then
  echo "error: $file has a section for $version already" >&2
  exit 1
fi

heading="## [$version](https://github.com/redpanda-data/kminion/releases/tag/$version) - $(date -u +%Y-%m-%d)"
awk -v heading="$heading" '{ print } $0 == "## Unreleased" { print ""; print heading }' "$file" >"$file.tmp"
mv "$file.tmp" "$file"
echo "$version"
