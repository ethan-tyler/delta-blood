#!/bin/sh
# Put the official Blood 0.0.24 for this machine into a new directory: blood.sh DIR [ARCHIVE]
# The digests are those of the immutable release v0.0.24 of anomalyco/blood, made from commit
# 41b020de0f8213cccfbd1d538d937ca0eb4b9c1a. A replaced or damaged archive fails before anything is unpacked.
set -eu

version=0.0.24
[ $# -ge 1 ] && [ $# -le 2 ] && [ -n "$1" ] || { echo "usage: $0 DIR [ARCHIVE]" >&2; exit 2; }
case $(uname -sm) in
    "Darwin arm64") host=macos-arm64 sha256=092cfc0b1a1b47b59e237d0ccf419a0c39ccc57e2f88b348fea947490574fac7 ;;
    "Linux x86_64") host=linux-x86_64 sha256=e17a873659d8efbc8b772a50fdfda5d4caa34918f03d69b7bbc519028aceda94 ;;
    *) echo "no Blood is pinned for $(uname -sm)" >&2; exit 1 ;;
esac
dir=$1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
archive=${2:-$work/blood.tar.gz}
[ $# -eq 2 ] || curl -fsSL --proto '=https' --retry 5 -o "$archive" \
    "https://github.com/anomalyco/blood/releases/download/v$version/blood-$version-$host.tar.gz"
if command -v sha256sum > /dev/null; then actual=$(sha256sum < "$archive"); else actual=$(shasum -a 256 < "$archive"); fi
[ "${actual%% *}" = "$sha256" ] || { echo "$archive isn't the pinned blood-$version-$host.tar.gz" >&2; exit 1; }
# Without -p: an existing directory is left alone.
mkdir "$dir"
tar -xzf "$archive" -C "$dir"
found=$("$dir/blood" --version)
case $found in "blood $version "*) echo "$found, $host, sha256 $sha256" ;; *) echo "unexpected version: $found" >&2; exit 1 ;; esac
