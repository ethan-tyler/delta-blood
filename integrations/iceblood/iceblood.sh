#!/bin/sh
# Put this repository's Delta reader into a scratch checkout of the pinned Iceblood, then test it or run SQL.
# It creates checkouts and never changes the inputs of one that exists.
set -eu

revision=88e881de0f0c67ee7900a125a4fe4f281809363c
# Blood 0.0.25 package.lock hashes and corresponding dependency trees.
dependencies="34e30df77accd39de278609f30181eeae12ff323e1950d86f8089570b24ef1a6:e2066c684e19a8de3b8521f63aa263cac5324645
8a1f379c2dc5c104a848d3054e63718cef44a8c8c8ce68e5d31af107378d34e9:6b61760b92d1d1d523bc021b44bd8f7ae4e67ad5
ec061b2fa95699e662451259f0102f0d1554c05b6800c08de4d7a5ea1469e0d4:04e0f7b8b9f310b49b7b64518adb5751707daee5
aba798d9b2015ce8b0b00bd7c4b261c4eb4dce4e5ebe5681493b44d6226e4b0a:2cfbede54bb67bcbca56b6960ff38107e7554a9a
d58d0c2b36e1df8e3498c151b0ec8464c39fba5f8e1ee25e1fbb2860a5a1f815:613f840091017975ff5fed3a7571cac535e98a2a"

# Git's variables may name another repository, work tree or index, as they do inside a hook. `env -i` because Git
# itself may fail under them.
for name in $(env -i PATH="$PATH" git rev-parse --local-env-vars) GIT_ATTR_SOURCE GIT_CEILING_DIRECTORIES \
    GIT_DEFAULT_HASH GIT_NAMESPACE GIT_TEMPLATE_DIR; do
    unset "$name"
done
export GIT_NO_REPLACE_OBJECTS=1

# What test can be split into, for machines that each have a checkout of their own.
parts="reader engine-1 engine-2"

remote=${ICEBLOOD_REMOTE:-https://github.com/nicosuave/iceblood.git}
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo=$(CDPATH= cd -- "$here/../.." && pwd)

usage() {
    cat >&2 <<USAGE
usage: $0 materialize DIR    create a scratch checkout with the reader in it, or verify the one that is there
       $0 verify DIR         prove that DIR is the pinned Iceblood plus this repository's files
       $0 test DIR [PART]    runner regressions, check, lint, native tests, development build and SQL fixtures,
                             or only one part of these: $parts
       $0 sql DIR SQL        run SQL with the CLI that test built
USAGE
    exit 2
}

die() { echo "$*" >&2; exit 1; }
say() { printf '+ %s\n' "$*"; "$@"; }

# Git without the user's settings, whose filters, hooks and ignored files could change or hide what is in a checkout.
plain_git() { GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 git -c core.hooksPath=/dev/null "$@"; }

# Every file that this repository adds, as "source<TAB>place in Iceblood".
added() {
    for f in "$repo"/pkg/delta/*.blood; do printf '%s\tpkg/delta/%s\n' "$f" "${f##*/}"; done
    for f in "$here"/pkg/delta_iceblood/*.blood; do printf '%s\tpkg/delta_iceblood/%s\n' "$f" "${f##*/}"; done
    for f in "$here"/tests/*.blood; do printf '%s\tpkg/engine/%s\n' "$f" "${f##*/}"; done
}

materialize() {
    if [ -e "$dir" ] || [ -L "$dir" ]; then verify; return; fi
    # Without -p, so that it fails if something else has made it meanwhile.
    mkdir "$dir"
    plain_git init -q --template= --object-format=sha1 "$dir"
    # Only the download may need the user's settings, such as a proxy.
    git --git-dir="$dir/.git" -c core.hooksPath=/dev/null fetch -q --depth 1 "$remote" "$revision"
    plain_git --git-dir="$dir/.git" --work-tree="$dir" checkout -q --detach "$revision"
    (cd "$dir" && plain_git --git-dir="$dir/.git" --work-tree="$dir" apply "$here/iceblood.patch")
    mkdir "$dir/pkg/delta" "$dir/pkg/delta_iceblood"
    added > "$work/added"
    while IFS="$(printf '\t')" read -r from to; do cp "$from" "$dir/$to"; done < "$work/added"
    verify
}

# DIR is a checkout of the pinned commit in its own place, not a way to another one.
check_place() {
    [ ! -L "$dir" ] || die "$dir is a symbolic link"
    [ -d "$dir" ] || die "$dir isn't a directory: run materialize first"
    dir=$(CDPATH= cd -- "$dir" && pwd -P)
    [ -d "$dir/.git" ] && [ ! -L "$dir/.git" ] || die "$dir has no .git directory of its own"
    place=$(cd "$dir" && plain_git rev-parse --path-format=absolute --show-toplevel --git-dir --git-common-dir) || die "$dir isn't a Git checkout"
    [ "$place" = "$(printf '%s\n' "$dir" "$dir/.git" "$dir/.git")" ] || die "$dir belongs to another repository or work tree"
    [ "$(plain_git --git-dir="$dir/.git" rev-parse HEAD)" = "$revision" ] || die "$dir isn't at Iceblood $revision"
}

# Writes the paths of all files in directory $1 to $2, without those in the paths below it that follow. Git isn't asked:
# it leaves out what is ignored, and what its index says hasn't changed.
list_files() {
    (
        cd "$1"
        list=$2
        shift 2
        for skipped in "$@"; do set -- "$@" -path "./$skipped" -prune -o; shift; done
        find . "$@" ! -type d ! -type f -print > "$work/odd"
        find . "$@" -name '*
*' -print >> "$work/odd"
        [ ! -s "$work/odd" ] || die "not a regular file: $(head -n 1 "$work/odd")"
        find . "$@" -type f -print > "$work/found"
        find . "$@" -type f -perm -u+x -print > "$work/found-executable"
        sed 's|^\./||' "$work/found" | LC_ALL=C sort > "$list"
        sed 's|^\./||' "$work/found-executable" > "$list.executable"
    )
}

# Git in a repository of our own that borrows the objects of DIR. Its index is the file $index.
work_git() { GIT_INDEX_FILE="$work/$index" plain_git --git-dir="$work/git" "$@"; }

# Prints the Git tree of what is on disk: the files of directory $1 listed in $2, byte for byte.
tree_of() {
    index=${2##*/}.index
    (cd "$1" && work_git hash-object -w --no-filters --stdin-paths < "$2") > "$2.hashes"
    paste "$2.hashes" "$2" > "$2.files"
    LC_ALL=C awk -v executable="$2.executable" '
        BEGIN { while ((getline path < executable) > 0) runs[path] = 1 }
        { path = substr($0, index($0, "\t") + 1); print ((path in runs) ? "100755 " : "100644 ") $0 }
    ' "$2.files" > "$2.entries"
    work_git update-index --add --index-info < "$2.entries"
    work_git write-tree
}

verify() {
    check_place
    rm -rf "$work/git" "$work"/*.index
    plain_git init -q --bare --template= --object-format=sha1 "$work/git"
    mkdir -p "$work/git/objects/info"
    printf '%s\n' "$dir/.git/objects" > "$work/git/objects/info/alternates"

    # What has to be there: the pin, the patch and the added files.
    index=expected.index
    work_git read-tree "$revision"
    work_git apply --cached "$here/iceblood.patch"
    added > "$work/added"
    while IFS="$(printf '\t')" read -r from to; do
        blob=$(work_git hash-object -w --no-filters "$from")
        work_git update-index --add --cacheinfo "100644,$blob,$to"
    done < "$work/added"
    expected=$(work_git write-tree)
    work_git -c core.quotePath=false ls-files > "$work/expected"
    LC_ALL=C sort "$work/expected" > "$work/expected-files"

    # What is there. Only the store, the dependencies and the CLI that Blood writes may be there, too.
    places=$(for d in $dependencies; do echo ".blood/pkgs/${d%%:*}"; done)
    # shellcheck disable=SC2086 # Hashes have no spaces.
    list_files "$dir" "$work/actual" .git .blood/store-main $places
    printf '%s\n' .blood/pkg-mutation.lock iceblood > "$work/outputs"
    LC_ALL=C sort "$work/expected-files" "$work/outputs" > "$work/allowed"
    LC_ALL=C comm -23 "$work/actual" "$work/allowed" > "$work/unexpected"
    if [ -s "$work/unexpected" ]; then
        sed 's/^/unexpected file: /' "$work/unexpected" >&2
        die "$dir has files that neither Iceblood nor this repository has"
    fi
    for output in .blood .blood/store-main .blood/pkgs $places; do
        [ ! -L "$dir/$output" ] || die "not a regular file: ./$output"
    done
    check_dependencies

    LC_ALL=C comm -23 "$work/actual" "$work/outputs" > "$work/inputs"
    mv "$work/actual.executable" "$work/inputs.executable"
    actual=$(tree_of "$dir" "$work/inputs")
    if [ "$expected" != "$actual" ]; then
        work_git diff-tree -r --name-status "$expected" "$actual" >&2
        die "$dir differs from this repository: materialize a new directory"
    fi
    # --ignored, as an ignored source here would be copied like any other.
    state=clean
    [ -z "$(plain_git -C "$repo" status --porcelain --ignored -- pkg integrations fixtures)" ] || state="with uncommitted changes"
    echo "delta-blood $(plain_git -C "$repo" rev-parse HEAD) ($state)"
    echo "iceblood    $revision"
    echo "tree        $actual"
}

# Blood compiles the dependencies' sources from here, so they are inputs, though pkg fetch writes them.
check_dependencies() {
    [ -d "$dir/.blood/pkgs" ] || return 0
    for found in "$dir"/.blood/pkgs/* "$dir"/.blood/pkgs/.[!.]*; do
        [ -e "$found" ] || [ -L "$found" ] || continue
        locked_tree=$(for d in $dependencies; do [ "${found##*/}" != "${d%%:*}" ] || echo "${d#*:}"; done)
        [ -n "$locked_tree" ] || die "unexpected dependency: $found"
        list_files "$found" "$work/dependency"
        # Not on top of the one before.
        rm -f "$work/dependency.index"
        [ "$(tree_of "$found" "$work/dependency")" = "$locked_tree" ] || die "the dependency in $found isn't the locked one"
    done
}

# Whether the step of part $1 is to run. Without a part, all do.
in_part() {
    # A step of no known part would run nowhere but in a whole test.
    known=$(for p in $parts; do [ "$p" != "$1" ] || echo yes; done)
    [ -n "$known" ] || die "no such part: $1"
    [ -z "$part" ] || [ "$part" = "$1" ]
}

# The part that tests file $1 of tests/. A new file is in engine-2 without being named here.
part_of() {
    case ${1##*/} in
        column_mapping_tests.blood | decimal_tests.blood) echo engine-1 ;;
        *) echo engine-2 ;;
    esac
}

# Build the engine once per part, even when running both parts locally.
engine_tests() {
    shard=$1
    shift
    if [ "$shard" = engine-1 ]; then set -- pkg/engine/sources_tests.blood; fi
    for f in "$here"/tests/*.blood; do
        if [ "$(part_of "$f")" = "$shard" ]; then set -- "$@" "pkg/engine/${f##*/}"; fi
    done
    # A helper reached by another file's tests can be a valid target without tests of its own.
    for f do
        names=$(blood map --kind test --names --file "$f")
        [ -n "$names" ] || die "no tests in $f"
    done
    say blood test "$@"
}

run_tests() {
    verify
    # From the checkout, so that it downloads nothing.
    if in_part reader; then ICEBLOOD_REMOTE=$dir say "$here/runner_tests.sh"; fi
    cd "$dir"
    say blood pkg fetch
    verify
    # In every part: without what it leaves in the checkout's store, each engine test takes twice as long.
    say blood check
    if in_part reader; then
        say blood lint pkg/delta pkg/delta_iceblood
        say blood test -k delta.
        # The patch touches the transport.
        say blood test pkg/objstore/faults_tests.blood
        # And what a scan does with restricted Parquet types.
        say blood test pkg/scan/parquet_types_tests.blood
        say blood test pkg/parquet/instants_tests.blood
    fi
    for engine in engine-1 engine-2; do
        if in_part "$engine"; then engine_tests "$engine"; fi
    done
    if in_part reader; then
        say blood build iceblood.main --dev -o iceblood
        say python3 "$repo/fixtures/check_iceblood.py" "$dir/iceblood"
        say python3 "$repo/fixtures/check_decimals.py" "$dir/iceblood"
        say python3 "$repo/fixtures/check_remote.py" "$dir/iceblood"
    fi
    # What was tested is still what was verified.
    verify
}

[ $# -ge 2 ] && [ -n "$2" ] || usage
command=$1
# A trailing slash would follow a link.
dir=$2
while [ "$dir" != / ] && [ "${dir%/}" != "$dir" ]; do dir=${dir%/}; done
case $dir in /*) ;; *) dir=$PWD/$dir ;; esac
work=$(mktemp -d)
work=$(CDPATH= cd -- "$work" && pwd -P)
trap 'rm -rf "$work"' EXIT
case $command in
    materialize) materialize ;;
    verify) verify ;;
    test)
        part=${3-}
        # An empty part isn't a whole test: it may be a variable that isn't set.
        [ $# -eq 2 ] || { [ $# -eq 3 ] && in_part "$part"; } || usage
        run_tests
        ;;
    sql) [ $# -eq 3 ] || usage; "$dir/iceblood" --no-init "$3" ;;
    *) usage ;;
esac
