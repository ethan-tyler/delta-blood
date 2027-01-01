#!/bin/sh
# Put the official Blood 0.0.25 for this machine into a new directory: blood.sh DIR [ARCHIVE]
# The digests are those of the immutable release v0.0.25 of anomalyco/blood, made from commit
# 427981f4d5a53da52eaa1f70b75170bd23c2de46. A replaced or damaged archive fails before anything is unpacked.
set -eu

version=0.0.25
[ $# -ge 1 ] && [ $# -le 2 ] && [ -n "$1" ] || { echo "usage: $0 DIR [ARCHIVE]" >&2; exit 2; }
case $(uname -sm) in
    "Darwin arm64") host=macos-arm64 sha256=d480f13c805a11a829297fd5dcc9cb0cef71fbcbbacae87725dd3edaabdbe566 ;;
    "Linux x86_64") host=linux-x86_64 sha256=0c5e90877eda2a174500dbe02f37b35b0c5e771a7e60919b3eb42cb517fd7e84 ;;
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
