#!/bin/sh
# Build Iceblood with this checkout's reader in a new directory and run Delta Acceptance Testing against it.
# CI runs this, too. The native tests and SQL fixtures aren't here: `iceblood.sh test` has them.
# It needs Blood on PATH and a Python with requirements.txt, which PYTHON may name.
set -eu

[ $# -ge 1 ] && [ $# -le 2 ] && [ -n "$1" ] || { echo "usage: $0 BUILD_DIR [PINNED_DAT_ARCHIVE]" >&2; exit 2; }
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo=$(CDPATH= cd -- "$here/.." && pwd)
case $1 in /*) build=$1 ;; *) build=$PWD/$1 ;; esac
archive=
if [ $# -eq 2 ]; then
    case $2 in /*) archive=$2 ;; *) archive=$PWD/$2 ;; esac
    [ -f "$archive" ] || { echo "no DAT archive at $archive" >&2; exit 2; }
fi
# An earlier build isn't what this checkout gives.
[ ! -e "$build" ] && [ ! -L "$build" ] || { echo "$build exists: name a new directory" >&2; exit 2; }

export PYTHONDONTWRITEBYTECODE=1
python=${PYTHON:-python3}
runner=$repo/integrations/iceblood/iceblood.sh

say() { printf '+ %s\n' "$*"; "$@"; }

say "$python" -m unittest discover -s "$here"
say "$runner" materialize "$build"
cd "$build"
say blood pkg fetch
say "$runner" verify "$build"
say blood build iceblood.main --dev -o iceblood
say "$python" "$here/run_dat.py" "$build/iceblood" ${archive:+--archive "$archive"}
# What was built is still what was verified.
say "$runner" verify "$build"
say shasum -a 256 "$build/iceblood"
