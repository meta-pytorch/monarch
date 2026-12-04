#!/usr/bin/env bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

set -euo pipefail

usage() {
    cat <<'EOF'
Usage: bash scripts/lint.sh [-a | --apply-patches] [--base REF | FILE ...]

Check changed files against origin/main by default, including uncommitted changes.
Use --base REF for a different PR base, or pass repository-relative file paths.
Use -a or --apply-patches to apply formatting fixes and add missing BSD headers.
Requires Python 3.11+ with venv support and rustup.
EOF
}

base=
apply_patches=false
while [[ $# != 0 ]]; do
    case $1 in
        -h|--help)
            usage
            exit 0
            ;;
        -a|--apply-patches)
            apply_patches=true
            shift
            ;;
        --base)
            if [[ $# -lt 2 || -z $2 ]]; then
                usage >&2
                exit 2
            fi
            base=$2
            shift 2
            ;;
        --)
            shift
            break
            ;;
        -*)
            usage >&2
            exit 2
            ;;
        *)
            break
            ;;
    esac
done

if [[ -n $base && $# != 0 ]]; then
    usage >&2
    exit 2
fi
base=${base:-origin/main}

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
lint_dir=.github/lint
work_dir=
cleanup() {
    local status=$?
    set +e
    rm -rf -- "$work_dir"
    exit "$status"
}
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 131' QUIT
trap 'exit 141' PIPE
trap 'exit 143' TERM
trap cleanup EXIT
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/monarch-lint.XXXXXX")
paths="$work_dir/paths"

if [[ $# != 0 ]]; then
    for path in "$@"; do
        if [[ ! -f $path || -L $path ]]; then
            printf 'Cannot lint %q. Pass a regular file path relative to the repository root.\n' "$path" >&2
            exit 2
        fi
    done
    printf '%s\0' "$@" > "$paths"
else
    if ! merge_base=$(git merge-base -- HEAD "$base"); then
        echo "Could not find a common ancestor with $base. Fetch the PR base, pass --base REF, or list files explicitly." >&2
        exit 2
    fi
    git diff --name-only --diff-filter=ACMRT -z "$merge_base" -- > "$paths"
    git ls-files --others --exclude-standard -z -- >> "$paths"
fi

if [[ ! -s "$paths" ]]; then
    echo "No changed files to lint."
    exit 0
fi

toolchain=$(< "$lint_dir/rustfmt-version")
if ! rustup run "$toolchain" rustfmt --version >/dev/null 2>&1; then
    rustup toolchain install "$toolchain" --profile minimal --component rustfmt --no-self-update
fi

python3 -m venv "$work_dir/venv"
lint_python="$work_dir/venv/bin/python"
"$lint_python" -m pip install --quiet --disable-pip-version-check -r "$lint_dir/requirements.txt"
lint_args=("$toolchain")
if [[ $apply_patches == true ]]; then
    lint_args+=(--apply-patches)
fi
"$lint_python" "$lint_dir/check.py" "${lint_args[@]}" < "$paths"
