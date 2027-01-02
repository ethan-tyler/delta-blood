#!/bin/sh
# Regressions of iceblood.sh: it leaves other checkouts alone, and nothing unexpected gets to Blood.
# It needs no Blood. ICEBLOOD_REMOTE may name a local checkout of the pinned Iceblood, so that nothing is downloaded.
set -eu

for name in $(env -i PATH="$PATH" git rev-parse --local-env-vars); do unset "$name"; done
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
runner=$here/iceblood.sh
top=$(mktemp -d)
top=$(CDPATH= cd -- "$top" && pwd -P)
trap 'rm -rf "$top"' EXIT
scratch=$top/scratch
victim=$top/victim
count=0

pass() { count=$((count + 1)); echo "PASS $1"; }
fail() { echo "FAIL $1" >&2; sed 's/^/    /' "$top/log" >&2; exit 1; }

# What is in directory $1, its .git and links included.
state() { (cd "$1" && find . \( -type f -exec cksum {} + \) -o \( -type l -exec ls -l {} + \) -o -print | LC_ALL=C sort); }

# A Blood that only notes that it was called.
mkdir "$top/bin"
export calls="$top/blood-calls"
cat > "$top/bin/blood" <<'SH'
#!/bin/sh
printf '%s\n' "$1" >> "$calls"
case $1 in
    map) if [ "$6" != "${empty_file-}" ]; then echo engine.example; fi ;;
    test) shift; printf '%s\n' "$@" >> "$calls" ;;
esac
SH
chmod +x "$top/bin/blood"

# Runs the runner, which has to fail for the reason $2 without calling Blood. $1 says what is wrong.
refused() {
    title=$1 reason=$2
    shift 2
    rm -f "$top/blood-calls"
    if PATH="$top/bin:$PATH" "$runner" "$@" > "$top/log" 2>&1; then fail "$title: it succeeded"; fi
    [ ! -e "$top/blood-calls" ] || fail "$title: Blood ran"
    grep -q -- "$reason" "$top/log" || fail "$title: the reason isn't \"$reason\""
}

# Neither test nor materialize accepts the scratch checkout as it is now, and neither changes it.
unusable() {
    state "$scratch" > "$top/before"
    refused "$1" "$2" test "$scratch"
    refused "$1" "$2" materialize "$scratch"
    state "$scratch" > "$top/after"
    cmp -s "$top/before" "$top/after" || fail "$1: the checkout changed"
    pass "$1"
}

# ---- Another checkout, with work in it that Git doesn't have

git init -q "$victim"
echo committed > "$victim/tracked"
git -C "$victim" add tracked
git -C "$victim" -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false commit -qm victim
echo edited > "$victim/tracked"
echo precious > "$victim/untracked"
state "$victim" > "$top/victim-before"
victim_is_safe() {
    state "$victim" > "$top/victim-after"
    cmp -s "$top/victim-before" "$top/victim-after" || { diff "$top/victim-before" "$top/victim-after" > "$top/log" || :; fail "$1: the other checkout changed"; }
}

# Every variable that names a repository, or part of one, names the victim.
redirected() {
    GIT_DIR=$victim/.git GIT_WORK_TREE=$victim GIT_COMMON_DIR=$victim/.git GIT_INDEX_FILE=$victim/.git/index \
        GIT_OBJECT_DIRECTORY=$victim/.git/objects GIT_PREFIX=pkg/ GIT_CONFIG_COUNT=1 \
        GIT_CONFIG_KEY_0=core.worktree GIT_CONFIG_VALUE_0=$victim "$@"
}

redirected "$runner" materialize "$scratch" > "$top/log" 2>&1 || { victim_is_safe materialize; fail "materialize under Git variables"; }
victim_is_safe "materialize under Git variables"
for path in pkg/delta/replay.blood pkg/delta_iceblood/checkpoint.blood; do
    [ -f "$scratch/$path" ] || fail "materialize under Git variables: $path is missing"
done
pass "materialize ignores inherited Git variables"
state "$scratch" > "$top/before"
for command in materialize verify; do
    redirected "$runner" "$command" "$scratch" > "$top/log" 2>&1 || fail "$command of a finished checkout"
    victim_is_safe "$command of a finished checkout"
done
state "$scratch" > "$top/after"
cmp -s "$top/before" "$top/after" || fail "a finished checkout changed"
pass "materialize and verify of a finished checkout change nothing"

: > "$victim/.git/delta-blood-scratch"
state "$victim" > "$top/victim-before"
refused "a checkout of something else" "isn't at Iceblood" materialize "$victim"
victim_is_safe "a checkout of something else"
pass "materialize leaves a checkout of something else alone"

# ---- Another place than the one that was named

ln -s "$scratch" "$top/link"
refused "a link to a checkout" "symbolic link" test "$top/link"
ln -s "$top/nowhere" "$top/dangling"
refused "a dangling link" "symbolic link" materialize "$top/dangling"
[ ! -e "$top/nowhere" ] || fail "a dangling link was followed"
pass "links in place of the checkout are refused"

mv "$scratch/.git" "$top/moved.git"
echo "gitdir: $top/moved.git" > "$scratch/.git"
unusable "a .git file is refused" "no .git directory of its own"
rm "$scratch/.git"
ln -s "$top/moved.git" "$scratch/.git"
unusable "a linked .git is refused" "no .git directory of its own"
rm "$scratch/.git"
mv "$top/moved.git" "$scratch/.git"

cp "$scratch/.git/config" "$top/config"
git --git-dir="$scratch/.git" config core.worktree "$victim"
unusable "a configured work tree elsewhere is refused" "another repository or work tree"
victim_is_safe "a configured work tree elsewhere"
cp "$top/config" "$scratch/.git/config"

cp "$scratch/.git/HEAD" "$top/HEAD"
other=$(git --git-dir="$scratch/.git" -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false commit-tree -m other "HEAD^{tree}")
echo "$other" > "$scratch/.git/HEAD"
unusable "another commit is refused" "isn't at Iceblood"
cp "$top/HEAD" "$scratch/.git/HEAD"

# ---- Inputs that Git doesn't report

mkdir -p "$scratch/.git/info"
printf 'extra.blood\n' >> "$scratch/.git/info/exclude"
echo 'namespace delta' > "$scratch/pkg/delta/extra.blood"
[ -z "$(git -C "$scratch" status --porcelain -- pkg/delta/extra.blood)" ] || fail "the extra source isn't ignored"
unusable "an ignored source is refused" "unexpected file: pkg/delta/extra.blood"
rm "$scratch/pkg/delta/extra.blood"
echo 'namespace delta_iceblood' > "$scratch/pkg/delta_iceblood/extra.blood"
unusable "an ignored adapter source is refused" "unexpected file: pkg/delta_iceblood/extra.blood"
rm "$scratch/pkg/delta_iceblood/extra.blood"

cp "$scratch/pkg/delta_iceblood/checkpoint.blood" "$top/checkpoint.blood"
echo '// edited' >> "$scratch/pkg/delta_iceblood/checkpoint.blood"
unusable "a changed adapter source is refused" "pkg/delta_iceblood/checkpoint.blood"
cp "$top/checkpoint.blood" "$scratch/pkg/delta_iceblood/checkpoint.blood"

# These are ignored by Iceblood's own .gitignore.
for path in pkg/delta/__pycache__/extra.blood target/package.blood pkg/delta/.blood/extra.blood pkg/delta/iceblood; do
    mkdir -p "$scratch/$(dirname "$path")"
    echo 'namespace delta' > "$scratch/$path"
    unusable "an ignored $path is refused" "unexpected file: $path"
    rm "$scratch/$path"
    rmdir "$scratch/$(dirname "$path")" 2>/dev/null || :
done

cp "$scratch/pkg/scan/plain.blood" "$top/plain"
git -C "$scratch" update-index --assume-unchanged pkg/scan/plain.blood
echo '// edited' >> "$scratch/pkg/scan/plain.blood"
unusable "an edit that the index hides is refused" "pkg/scan/plain.blood"
cp "$top/plain" "$scratch/pkg/scan/plain.blood"

mv "$scratch/pkg/delta/path.blood" "$top/path.blood"
ln -s "$top/path.blood" "$scratch/pkg/delta/path.blood"
unusable "a linked source is refused" "not a regular file: ./pkg/delta/path.blood"
rm "$scratch/pkg/delta/path.blood"
mv "$top/path.blood" "$scratch/pkg/delta/path.blood"

# ---- The parts of a test

for part in "" other "engine-1 engine-2"; do refused "the part \"$part\"" "no such part" test "$scratch" "$part"; done
pass "an unknown part is refused"

# The reader part runs this file, so only the others run here, with the Blood that only notes its calls.
for part in engine-1 engine-2; do
    rm -f "$calls"
    PATH="$top/bin:$PATH" "$runner" test "$scratch" "$part" > "$top/log" 2>&1 || fail "the part $part"
    [ "$(grep -cx test "$calls")" = 1 ] || fail "$part must call blood test once"
    {
        if [ "$part" = engine-1 ]; then echo pkg/engine/sources_tests.blood; fi
        for f in "$here"/tests/*.blood; do
            case ${f##*/} in
                column_mapping_tests.blood | decimal_tests.blood) wanted=engine-1 ;;
                *) wanted=engine-2 ;;
            esac
            if [ "$part" = "$wanted" ]; then printf 'pkg/engine/%s\n' "${f##*/}"; fi
        done
    } | LC_ALL=C sort > "$top/wanted"
    grep '^pkg/engine/' "$calls" | LC_ALL=C sort > "$top/called"
    diff "$top/wanted" "$top/called" > "$top/log" || fail "$part doesn't run every engine file once"
done
pass "each engine part runs all its files once in one call"

empty=pkg/engine/decimal_tests.blood
if empty_file=$empty PATH="$top/bin:$PATH" "$runner" test "$scratch" engine-1 > "$top/log" 2>&1; then
    fail "an engine file without tests passed"
fi
grep -Fq "no tests in $empty" "$top/log" || fail "the file without tests wasn't named"
pass "an engine file without tests is refused"

# What each job of the workflow is, without comments, quotes and the layout of lists: its runner, the part that it tests,
# the jobs that it needs, its condition and the parts that it requires.
ci_jobs() {
    awk '
        { sub(/^[ \t]*#.*/, ""); sub(/[ \t]#.*/, ""); gsub(/["\047]/, "") }
        /^[^ ]/ { jobs = /^jobs:/; next }
        !jobs || !NF { next }
        { match($0, /^ */); indent = RLENGTH }
        !job_indent { job_indent = indent }
        indent == job_indent { job = $1; sub(/:$/, "", job); key_indent = 0; key = ""; next }
        !key_indent { key_indent = indent }
        indent == key_indent && !/^ *- / { key = $1 }
        key == "runs-on:" { print job, "runs-on", $2 }
        key == "name:" && indent == key_indent { sub(/^ *name: */, ""); print job, "name", $0 }
        key == "if:" { sub(/^ *if: */, ""); print job, "if", $0 }
        key == "env:" && match($0, /PART: *[^ ,}]+/) { part = substr($0, RSTART + 5, RLENGTH - 5); sub(/^ */, "", part); print job, "part", part }
        key == "needs:" { sub(/^ *needs:/, ""); gsub(/[][,]/, " "); for (i = 1; i <= NF; i++) if ($i != "-") print job, "needs", $i }
        /for part in / { sub(/.*for part in /, ""); sub(/;.*/, ""); for (i = 1; i <= NF; i++) print job, "requires", $i }
    ' "$1"
}

ci_jobs "$here/../../.github/workflows/ci.yml" > "$top/jobs"
parts=$(sed -n 's/^parts="\(.*\)"$/\1/p' "$runner")
for platform in linux-x86_64:ubuntu-24.04 macos-arm64:macos-15; do
    os=${platform#*:} platform=${platform%%:*}
    cp "$top/jobs" "$top/log"
    gate=$(sed -n "s/ name Native ($platform)\$//p" "$top/jobs")
    grep -Fxq "$gate if always()" "$top/jobs" || fail "CI, $platform: the required check can be skipped"
    for part in $parts; do
        job=$platform-$part
        for fact in "$job runs-on $os" "$job part $part" "$gate needs $job"; do
            grep -Fxq -- "$fact" "$top/jobs" || fail "CI, $platform, $part: no \"$fact\""
        done
        # Both checks have the steps of the first.
        grep -q -- " requires $part\$" "$top/jobs" || fail "CI doesn't require the part $part"
    done
done
pass "CI runs every part on both platforms and requires it"

# ---- What Blood itself leaves behind

mkdir -p "$scratch/.blood/store-main" "$scratch/.blood/pkgs"
: > "$scratch/.blood/pkg-mutation.lock"
: > "$scratch/iceblood"
"$runner" verify "$scratch" > "$top/log" 2>&1 || fail "Blood's own output is accepted"
pass "Blood's own output is accepted"
echo 'namespace delta' > "$scratch/.blood/extra.blood"
unusable "a source beside Blood's store is refused" "unexpected file: .blood/extra.blood"
rm "$scratch/.blood/extra.blood"
mkdir "$scratch/.blood/pkgs/other"
unusable "an unknown dependency is refused" "unexpected dependency"
rmdir "$scratch/.blood/pkgs/other"
for hash in $(sed -n 's/.*hash: "blake3:\([0-9a-f]*\)".*/\1/p' "$scratch/package.lock"); do
    locked=$scratch/.blood/pkgs/$hash
    mkdir "$locked"
    echo 'namespace changed' > "$locked/extra.blood"
    unusable "a changed dependency is refused: $hash" "isn't the locked one"
    rm -r "$locked"
done
rm "$scratch/iceblood"
ln -s "$victim/tracked" "$scratch/iceblood"
unusable "a link in place of the binary is refused" "not a regular file: ./iceblood"
victim_is_safe "a link in place of the binary"
rm "$scratch/iceblood"

"$runner" verify "$scratch" > "$top/log" 2>&1 || fail "the checkout is as it was"
echo "PASS — $count runner regressions"
