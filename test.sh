#!/usr/bin/env bash
#
# CI unit-test hook for the DAB repo.
#
# This is the single entry point the CircleCI `test` job invokes (via the
# Dockerfile `test` stage). Data teams generally should not need to edit the
# Dockerfile or CI config: just drop pytest files (test_*.py / *_test.py) under
# a bundle's `tests/` directory (bundles/<bundle>/tests/) and they run here.
#
# Usage:
#   ./test.sh              # run every bundle's tests, each isolated (as CI runs)
#   ./test.sh <bundle>     # run just one bundle, using the IDENTICAL PYTHONPATH
#                          # this script builds for CI. Prefer this over a manual
#                          # `PYTHONPATH=... pytest ...` one-liner, which can drift
#                          # from the real per-bundle path (it must also include
#                          # every src/ subdir for bare imports like
#                          # `import generic_helpers`).
#
# PER-BUNDLE ISOLATION: each bundle's tests run in their OWN pytest process, with
# only that bundle's source tree on PYTHONPATH. This mirrors the Databricks
# runtime (each source file's own directory is on sys.path) and prevents bundles
# with duplicate top-level module names (e.g. two `synthetic_data` packages) or
# bare imports (`import generic_helpers`) from colliding in a single shared path.
# For that reason we do NOT run a single `pytest` across the whole repo.
#
# Unit tests are OPTIONAL. If no bundle has test files this hook is a no-op and
# exits 0, so it never blocks a PR that hasn't opted in. As soon as a test file
# exists, a failing test exits non-zero, fails the docker build, and fails the PR.
set -euo pipefail

cd "$(dirname "$0")"

# Optional first argument: restrict the run to a single bundle (by its directory
# name, or its path under bundles/). Building its PYTHONPATH through this same
# loop guarantees a local single-bundle run matches CI exactly.
only_bundle="${1:-}"

# pytest-cov is optional: emit a per-bundle Cobertura report when it's installed
# (non-gating for databricks repos), but still run tests without it.
have_cov=0
if python -c "import pytest_cov" >/dev/null 2>&1; then
  have_cov=1
fi

mkdir -p test-results
overall_rc=0
ran_any=0

# Discover bundles by their databricks.yml — a bundle IS a directory that contains
# one. Deriving test dirs from the actual bundle definitions (instead of a
# fixed-depth glob like bundles/*/tests) makes discovery depth-agnostic, so no
# bundle is ever silently skipped, wherever its databricks.yml lives.
while IFS= read -r dab; do
  bundle_dir="$(dirname "$dab")"
  tests_dir="$bundle_dir/tests"
  [ -d "$tests_dir" ] || continue

  # Name for display and per-bundle report files. Use the bundle's path under
  # bundles/ with '/' -> '-' so two bundles can never collide on a report name.
  bundle_rel="${bundle_dir#bundles/}"
  bundle_name="$(printf '%s' "$bundle_rel" | tr '/' '-')"

  # If a single bundle was requested, skip the rest. Accept its path under
  # bundles/, the slug, or the bare directory name.
  if [ -n "$only_bundle" ] \
     && [ "$only_bundle" != "$bundle_rel" ] \
     && [ "$only_bundle" != "$bundle_name" ] \
     && [ "$only_bundle" != "$(basename "$bundle_dir")" ]; then
    continue
  fi

  # Only bundles that actually have pytest files (opt-in). `-print -quit` stops
  # find after the first match so the pipe can't SIGPIPE find under pipefail.
  if ! find "$tests_dir" -type f \( -name 'test_*.py' -o -name '*_test.py' \) \
       -print -quit 2>/dev/null | grep -q .; then
    continue
  fi

  src_dir="$bundle_dir/src"

  # Build PYTHONPATH for THIS bundle only: its src root plus every subdirectory
  # under src that holds Python code. Adding src lets namespaced imports resolve
  # (`from silver.transforms import ...`); adding the subdirs lets bare, sibling
  # imports resolve (`import generic_helpers`), matching the Databricks runtime.
  pp=""
  if [ -d "$src_dir" ]; then
    pp="$src_dir"
    for d in $(find "$src_dir" -type d -not -path '*/__pycache__*' 2>/dev/null); do
      [ "$d" = "$src_dir" ] && continue
      pp="$pp:$d"
    done
  fi

  cov_args=()
  if [ "$have_cov" = "1" ] && [ -d "$src_dir" ]; then
    cov_args+=("--cov=$src_dir" \
               "--cov-report=xml:test-results/coverage-${bundle_name}.xml" \
               "--cov-report=term-missing")
  fi

  echo "==> Running unit tests for bundle: $bundle_name"
  set +e
  # Set PYTHONPATH to ONLY this bundle's tree (do not append an inherited
  # PYTHONPATH): letting another bundle's src leak in would let duplicate
  # top-level modules resolve from the wrong bundle and break isolation.
  PYTHONPATH="$pp" \
    python -m pytest "$tests_dir" \
      ${cov_args[@]+"${cov_args[@]}"} \
      --junitxml="test-results/junit-${bundle_name}.xml"
  rc=$?
  set -e
  ran_any=1
  # Exit code 5 = "no tests collected"; treat as a non-fatal skip. Anything else
  # non-zero is a real failure that must fail the build/PR.
  if [ "$rc" -ne 0 ] && [ "$rc" -ne 5 ]; then
    overall_rc="$rc"
  fi
done < <(find bundles -name databricks.yml -not -path '*/__pycache__*' 2>/dev/null | sort)

# Safety net: warn about any tests/ dir that holds test files but is NOT a bundle's
# own tests/ (i.e. no databricks.yml beside it), so such tests are never skipped in
# silence. The fix is to move them under a real bundle's tests/ directory.
while IFS= read -r t; do
  [ -f "$(dirname "$t")/databricks.yml" ] && continue
  if find "$t" -type f \( -name 'test_*.py' -o -name '*_test.py' \) \
       -print -quit 2>/dev/null | grep -q .; then
    echo "WARNING: found test files under '$t', which is not inside a bundle" >&2
    echo "         (no databricks.yml beside it) and will NOT be run. Move them" >&2
    echo "         under a bundle's tests/ directory (next to its databricks.yml)." >&2
  fi
done < <(find bundles -type d -name tests -not -path '*/__pycache__*' 2>/dev/null | sort)

if [ "$ran_any" = "0" ]; then
  if [ -n "$only_bundle" ]; then
    echo "No unit tests found for bundle '$only_bundle' (test_*.py / *_test.py). Skipping — PR not blocked."
  else
    echo "No unit tests found in any bundle's tests/ directory (test_*.py / *_test.py). Skipping — PR not blocked."
  fi
  exit 0
fi

exit "$overall_rc"
