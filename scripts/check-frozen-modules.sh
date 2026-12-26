#!/usr/bin/env bash

## Fail when a frozen module changes.
##
## A frozen module passes an anonymous function to `mria'. On a replicant, `mria' sends the
## function to a core node. The core node can call it only when its build of the module has
## the same MD5. So a change of the module breaks the calls between two releases during a
## rolling upgrade.
##
## The text of a comment line can change, for example the copyright year. The number of
## lines must stay the same, because the log macros compile the line number into the module.
##
## This check does not see a change of an included header file.

set -euo pipefail

cd -P -- "$(dirname -- "$0")/.."

FROZEN_MODULES=(
    ## Make changes in emqx_retainer_mnesia_v2.erl
    apps/emqx_retainer/src/emqx_retainer_mnesia.erl
)

BASE_REF="${BEFORE_REF:-${1:-}}"
if [ -z "$BASE_REF" ]; then
    echo "Usage: $0 <base-ref>, or set BEFORE_REF"
    exit 1
fi
if ! BASE="$(git merge-base "$BASE_REF" HEAD)"; then
    ## For example the first push of a branch, which has no previous commit.
    echo "No common commit with '$BASE_REF', skipped"
    exit 0
fi

mask_comments() {
    sed -E 's/^([[:space:]]*%).*$/\1/'
}

failed=0
for file in "${FROZEN_MODULES[@]}"; do
    if ! git cat-file -e "$BASE:$file" 2>/dev/null; then
        echo "$file: not in the base commit, skipped"
        continue
    fi
    if ! [ -f "$file" ]; then
        echo "$file: a frozen module must not be deleted"
        failed=1
    elif ! diff -u --label "base/$file" --label "$file" \
        <(git show "$BASE:$file" | mask_comments) <(mask_comments < "$file"); then
        echo "$file: a frozen module must not change, see the comments in $0"
        failed=1
    fi
done
exit "$failed"
