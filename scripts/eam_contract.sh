#!/usr/bin/env bash
set -euo pipefail

ams_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
eam_dir=${1:-"$ams_root/../coding_agent/eam"}
ref_file="$ams_root/.github/eam-ref"

if [[ ! -f "$eam_dir/Cargo.toml" ]]; then
    echo "EAM workspace not found at $eam_dir" >&2
    exit 1
fi

if [[ "${EAM_CONTRACT_ALLOW_DRIFT:-0}" == "1" ]]; then
    echo "WARNING: EAM pin and clean-worktree checks are disabled (EAM_CONTRACT_ALLOW_DRIFT=1)." >&2
else
    if [[ ! -f "$ref_file" ]]; then
        echo "EAM pin not found at $ref_file" >&2
        exit 1
    fi
    expected=$(<"$ref_file")
    if ! actual=$(git -C "$eam_dir" rev-parse HEAD 2>/dev/null); then
        echo "Cannot resolve the EAM checkout's HEAD; set EAM_CONTRACT_ALLOW_DRIFT=1 only for development." >&2
        exit 1
    fi
    if [[ "$actual" != "$expected" ]]; then
        echo "EAM HEAD $actual does not match .github/eam-ref $expected; set EAM_CONTRACT_ALLOW_DRIFT=1 only for development." >&2
        exit 1
    fi
    if [[ -n "$(git -C "$eam_dir" status --porcelain -- .)" ]]; then
        echo "EAM checkout is dirty; use a clean checkout or set EAM_CONTRACT_ALLOW_DRIFT=1 only for development." >&2
        exit 1
    fi
fi

if [[ "${EAM_TEST_SKIP_PG:-0}" == "1" ]]; then
    echo "EAM_TEST_SKIP_PG is deprecated: PG-only test targets are never selected." >&2
fi

cd "$eam_dir"
metadata=$(cargo metadata --locked --no-deps --format-version 1)
selected_targets=$(python3 -c '
import json
import sys

metadata = json.load(sys.stdin)
package = next((p for p in metadata["packages"] if p["name"] == "eam-l1"), None)
if package is None:
    raise SystemExit("cargo metadata did not contain eam-l1")
extra = {"ddl_snapshots", "equivalence", "scale"}
names = sorted(
    target["name"]
    for target in package["targets"]
    if "test" in target["kind"]
    and (target["name"].startswith("ams_") or target["name"] in extra)
)
print("\n".join(names))
' <<< "$metadata")
ams_target_count=$(printf '%s\n' "$selected_targets" | awk '/^ams_/{count++} END {print count + 0}')

if [[ "$ams_target_count" -eq 0 ]]; then
    message="Skipping EAM contract: the pinned EAM revision has no ams_* integration test targets."
    if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
        echo "::notice::$message"
    else
        echo "$message"
    fi
    exit 0
fi

target_args=()
while IFS= read -r target; do
    if [[ -n "$target" ]]; then
        target_args+=(--test "$target")
    fi
done <<< "$selected_targets"

test_list=$(cargo test --release --locked -p eam-l1 --features ams "${target_args[@]}" -- --list 2>&1)
counts=$(printf '%s\n' "$test_list" | awk '
    /Running tests\/ams_/ { in_ams = 1; next }
    /Running tests\// { in_ams = 0; next }
    /: test$/ { total++; if (in_ams) ams++ }
    END { printf "%d %d\n", total + 0, ams + 0 }
')
test_count=${counts%% *}
ams_test_count=${counts##* }
if [[ "$ams_test_count" -eq 0 ]]; then
    message="Skipping EAM contract: ams_* test targets contain zero tests."
    if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
        echo "::notice::$message"
    else
        echo "$message"
    fi
    exit 0
fi

echo "Running $test_count EAM contract tests from $ams_target_count ams_* targets and related equivalence/scale/DDL targets."
cargo test --release --locked -p eam-l1 --features ams --no-fail-fast "${target_args[@]}"
