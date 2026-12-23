#!/bin/sh
# Vercel "Ignored Build Step" for the demo (vercel.json ignoreCommand).
# Runs from examples/nextjs-todos. Vercel reads the exit code:
#   0 = nothing in this folder changed, skip the build
#   1 = build
# Any other code (git's 128 for a missing commit, for example) marks the
# deployment as failed, so every error below ends in exit 1 and the demo builds.
#
# Vercel clones shallowly, so the previously deployed commit is often not in
# the clone. Fetch it if we can; if not, build rather than guess.

export GIT_TERMINAL_PROMPT=0

prev="${VERCEL_GIT_PREVIOUS_SHA:-}"
cur="${VERCEL_GIT_COMMIT_SHA:-HEAD}"

if [ -z "$prev" ]; then
  # First deployment of this branch: compare with the parent commit, if the
  # clone has one.
  prev=$(git rev-parse --verify --quiet 'HEAD^' 2>/dev/null) || {
    echo "No parent commit in the clone; building."
    exit 1
  }
fi

has_commit() {
  git cat-file -e "$1^{commit}" 2>/dev/null
}

if ! has_commit "$prev"; then
  echo "Previous deployment commit $prev is not in the clone; fetching it."
  git fetch --quiet --no-tags --depth=1 origin "$prev" >/dev/null 2>&1
  if ! has_commit "$prev"; then
    echo "Could not fetch $prev; building."
    exit 1
  fi
fi

if ! has_commit "$cur"; then
  echo "Commit $cur is not in the clone; building."
  exit 1
fi

if git diff --quiet "$prev" "$cur" -- . 2>/dev/null; then
  echo "No changes in examples/nextjs-todos since $prev; skipping the build."
  exit 0
fi

echo "examples/nextjs-todos changed since $prev (or the diff failed); building."
exit 1
