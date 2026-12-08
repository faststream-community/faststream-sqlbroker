#!/usr/bin/env bash
# Pass the candidate wheel path as the first argument. This checks its V1 migration
# schema on PostgreSQL, MySQL, and SQLite with the minimum and latest compatible
# SQLAlchemy versions. Before the first V1 release, it uses the checkout's tests.
# Once a V1 baseline exists, it runs the first release's tests against both wheels.
# CI passes --include-candidate-tag because the version can still match a published
# wheel. During publication the matching tag can exist before its wheel is on PyPI.
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 || ($# -eq 2 && ${2:-} != --include-candidate-tag) ]]; then
    echo "Usage: $0 WHEEL [--include-candidate-tag]" >&2
    exit 2
fi

wheel=$(realpath "$1")
project_dir=$(git rev-parse --show-toplevel)
contract_dir=tests/migrations/competing_consumers_v1
check_dir=$(mktemp -d)
trap 'rm -rf "$check_dir"' EXIT
cd "$project_dir"

wheel_name=${wheel##*/}
candidate_version=${wheel_name#faststream_sqlbroker-}
candidate_version=${candidate_version%%-*}

baseline_version=
for tag in $(git tag --sort=creatordate --list 'v[0-9]*'); do
    if [[ "${tag#v}" == "$candidate_version" && ${2:-} != --include-candidate-tag ]]; then
        continue
    fi
    if git cat-file -e "$tag:$contract_dir/postgresql.sql" 2>/dev/null; then
        baseline_version=${tag#v}
        break
    fi
done

# Keep the tests and their fixtures together, outside the import path of the checkout.
contract_files=(tests/{__init__,conftest,helpers}.py tests/migrations/__init__.py "$contract_dir")
if [[ -n "$baseline_version" ]]; then
    git archive "v$baseline_version" "${contract_files[@]}" | tar -x -C "$check_dir"
else
    tar -cf - "${contract_files[@]}" | tar -x -C "$check_dir"
fi

cd "$check_dir"
for sqlalchemy_requirement in 'sqlalchemy==2.0.44' 'sqlalchemy'; do
    python -m venv --clear env
    env/bin/pip install "$wheel" "$sqlalchemy_requirement" pytest pytest-asyncio pytest-xdist aiosqlite asyncpg asyncmy cryptography
    env/bin/python -m pytest -n auto -q "$contract_dir"
    if [[ -n "$baseline_version" ]]; then
        env/bin/pip install --no-deps --only-binary=:all: --force-reinstall "faststream-sqlbroker==$baseline_version"
        env/bin/python -m pytest -n auto -q "$contract_dir"
    fi
done
