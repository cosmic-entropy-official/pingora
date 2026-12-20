#!/usr/bin/env bash
# Bring the Edgy Pingora fork up to date with cloudflare/pingora.
#
# The fork keeps Edgy's changes as a short stack of commits on top of an upstream
# release tag, one branch per upstream minor version:
#
#   edgy/v0.9 = 0.9.1 (upstream tag) + Edgy patches
#
# This script:
#   1. merges upstream main into the fork's main (so `main` keeps tracking upstream);
#   2. finds the newest upstream release tag (or --tag X.Y.Z);
#   3. builds a `sync/<tag>` branch holding the Edgy patches on that release:
#      - same minor as the current patch branch (0.9.1 -> 0.9.2): merge the tag into it;
#      - new minor (0.9 -> 0.10): rebase the patch stack onto the tag. Patches that
#        upstream already contains are dropped automatically (same patch-id), and
#        merge commits are flattened.
#   4. with --push: pushes `sync/<tag>` and, for a new minor, creates the target branch
#      `edgy/vX.Y` at the pristine upstream tag, so a pull request sync/<tag> -> edgy/vX.Y
#      shows exactly the Edgy patches (or, for a patch release, exactly the upstream delta).
#
# Exit codes: 0 done or already up to date, 2 conflicts, 1 any other failure. On a
# conflict a local run (without --push) leaves the rebase/merge in progress to resolve
# by hand; a --push run aborts it.
#
# Usage: edgy/sync-upstream.sh [--tag X.Y.Z] [--push] [--remote origin]
#            [--upstream-url URL] [--skip-main]
# Writes key=value results to $GITHUB_OUTPUT when set (used by the workflow).

set -euo pipefail

UPSTREAM_URL="https://github.com/cloudflare/pingora.git"
REMOTE="origin"
TAG=""
PUSH=0
SKIP_MAIN=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --tag) TAG="$2"; shift 2 ;;
        --push) PUSH=1; shift ;;
        --remote) REMOTE="$2"; shift 2 ;;
        --upstream-url) UPSTREAM_URL="$2"; shift 2 ;;
        --skip-main) SKIP_MAIN=1; shift ;;
        -h|--help) sed -n '2,30p' "$0"; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 1 ;;
    esac
done

out() {
    echo "$1=$2"
    if [[ -n "${GITHUB_OUTPUT:-}" ]]; then echo "$1=$2" >> "$GITHUB_OUTPUT"; fi
}

if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
    echo "working tree has uncommitted changes; commit or stash them first" >&2
    exit 1
fi

git remote get-url upstream >/dev/null 2>&1 || git remote add upstream "$UPSTREAM_URL"
git fetch --quiet --tags upstream '+refs/heads/main:refs/remotes/upstream/main'
git fetch --quiet "$REMOTE" '+refs/heads/*:refs/remotes/'"$REMOTE"'/*'

# 1. Keep the fork's main tracking upstream main (main only adds files under edgy/
#    and .github/workflows/edgy-*, so this merge does not conflict in practice).
if [[ $SKIP_MAIN -eq 0 ]]; then
    if git merge-base --is-ancestor upstream/main "$REMOTE/main"; then
        out main_status up-to-date
    else
        git checkout --quiet -B edgy-sync-main "$REMOTE/main"
        if git merge --quiet --no-edit -m "Merge upstream main into the Edgy fork" upstream/main; then
            out main_status merged
            if [[ $PUSH -eq 1 ]]; then git push --quiet "$REMOTE" HEAD:main; fi
        else
            git merge --abort
            out main_status conflict
        fi
    fi
fi

# 2. Target release and current patch branch.
if [[ -z "$TAG" ]]; then
    TAG=$(git tag -l '[0-9]*.[0-9]*.[0-9]*' --sort=-v:refname | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | head -n1)
fi
git rev-parse --verify --quiet "refs/tags/$TAG" >/dev/null || { echo "no upstream tag $TAG" >&2; exit 1; }
MINOR="${TAG%.*}"
DEST="edgy/v$MINOR"

CUR=$(git for-each-ref --format='%(refname:lstrip=3)' "refs/remotes/$REMOTE/edgy/v*" \
    | grep -E '^edgy/v[0-9]+\.[0-9]+$' | sort -V | tail -n1)
[[ -n "$CUR" ]] || { echo "no edgy/vX.Y patch branch on $REMOTE" >&2; exit 1; }
BASE=$(git describe --tags --abbrev=0 --match '[0-9]*.[0-9]*.[0-9]*' "$REMOTE/$CUR")
out tag "$TAG"
out current_branch "$CUR"
out current_base "$BASE"
out dest_branch "$DEST"

if git merge-base --is-ancestor "$TAG" "$REMOTE/$CUR"; then
    echo "$CUR already contains $TAG"
    out status up-to-date
    exit 0
fi
if [[ "$(printf '%s\n%s\n' "$BASE" "$TAG" | sort -V | tail -n1)" != "$TAG" ]]; then
    echo "$TAG is older than $CUR's base $BASE; nothing to do"
    out status up-to-date
    exit 0
fi

WORK="sync/$TAG"
out work_branch "$WORK"
echo "patches on $CUR (base $BASE):"
git log --no-merges --format='  %h %s' "$BASE..$REMOTE/$CUR"

# 3. Build the sync branch.
conflict() {
    echo
    git diff --name-only --diff-filter=U | sed 's/^/  conflicted: /'
    out conflicted_files "$(git diff --name-only --diff-filter=U | tr '\n' ' ')"
    out status conflict
    if [[ $PUSH -eq 1 ]]; then
        # Unattended run: leave the repository clean; the workflow reports the conflict.
        git "$1" --abort || true
    else
        echo "CONFLICT while moving the Edgy patches onto $TAG; the $1 is left in progress"
        echo "on branch $WORK. Resolve the files above, 'git add' them, run"
        echo "'git $1 --continue' (repeat until done), build and test, then push $WORK and"
        echo "open a pull request into $DEST (create $DEST from the $TAG tag first if it is new)."
    fi
    exit 2
}

if [[ "$DEST" == "$CUR" ]]; then
    # Patch release of the same minor: merge, so the branch Edgy builds from only
    # moves forward.
    git checkout --quiet -B "$WORK" "$REMOTE/$CUR"
    git merge --quiet --no-edit -m "Merge upstream $TAG into $DEST" "$TAG" || conflict merge
    out mode merge
else
    # New minor: replay the patch stack onto the new release.
    git checkout --quiet -B "$WORK" "$REMOTE/$CUR"
    git rebase --quiet --onto "$TAG" "$BASE" || conflict rebase
    out mode rebase
fi
echo
echo "$WORK = $TAG + Edgy patches:"
git log --no-merges --format='  %h %s' "$TAG..$WORK"

# 4. Publish.
if [[ $PUSH -eq 1 ]]; then
    if ! git rev-parse --verify --quiet "refs/remotes/$REMOTE/$DEST" >/dev/null; then
        git push --quiet "$REMOTE" "refs/tags/$TAG^{commit}:refs/heads/$DEST"
    fi
    git push --quiet --force "$REMOTE" "$WORK:refs/heads/$WORK"
fi
out status ready
