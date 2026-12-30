#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 3 ]]; then
    echo "Usage: $0 <rows> [seconds=600] [baseline_commit=d205fc0]" >&2
    exit 2
fi

rows=$1
seconds=${2:-600}
baseline_commit=${3:-d205fc0}
runs=${PHASE_E7A_BENCH_RUNS:-3}
start_run=${PHASE_E7A_START_RUN:-1}
if [[ ! "$start_run" =~ ^[0-9]+$ ]] || [[ "$start_run" -eq 0 ]]; then
    echo "PHASE_E7A_START_RUN must be a positive integer" >&2
    exit 2
fi
if [[ "$start_run" -gt "$runs" ]]; then
    echo "PHASE_E7A_START_RUN must not exceed PHASE_E7A_BENCH_RUNS" >&2
    exit 2
fi
if [[ ! "$rows" =~ ^[0-9]+$ ]] || [[ "$rows" -eq 0 ]]; then
    echo "rows must be a positive integer" >&2
    exit 2
fi
if [[ ! "$seconds" =~ ^[0-9]+$ ]] || [[ "$seconds" -eq 0 ]]; then
    echo "seconds must be a positive integer" >&2
    exit 2
fi
if [[ ! "$runs" =~ ^[0-9]+$ ]] || [[ "$runs" -eq 0 ]]; then
    echo "PHASE_E7A_BENCH_RUNS must be a positive integer" >&2
    exit 2
fi

case "$rows" in
    100000) test_name=delete_heavy_mixed_workload_readings_100k ;;
    1000000) test_name=delete_heavy_mixed_workload_readings_1m ;;
    *)
        echo "supported row counts are 100000 and 1000000" >&2
        exit 2
        ;;
esac

ams_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
workdir="$ams_root/target/tmp/phase_e_7a_${rows}_${baseline_commit}_${seconds}s"
mkdir -p "$workdir"

git -C "$ams_root" rev-parse --verify "$baseline_commit^{commit}" >/dev/null
if [[ ! -d "$workdir/crates/pg-engine" ]]; then
    git -C "$ams_root" archive "$baseline_commit" | tar -x -C "$workdir"
fi
cp "$ams_root/crates/pg-engine/tests/phase_e_index_lifecycle.rs" \
    "$workdir/crates/pg-engine/tests/phase_e_index_lifecycle.rs"

run_one() {
    local side=$1
    local workdir=$2
    local log=$3
    if [[ "$side" == "before" ]]; then
        (
            cd "$workdir"
            PHASE_E7A_MEASURE_ONLY=1 PHASE_E7A_BENCH_SECONDS="$seconds" \
                cargo test --release -p pg-engine \
                --test phase_e_index_lifecycle "$test_name" \
                -- --ignored --nocapture > "$log" 2>&1
        )
    else
        (
            cd "$ams_root"
            PHASE_E7A_MEASURE_ONLY=1 PHASE_E7A_BENCH_SECONDS="$seconds" \
                cargo test --release -p pg-engine \
                --test phase_e_index_lifecycle "$test_name" \
                -- --ignored --nocapture > "$log" 2>&1
        )
    fi
}

read_metrics() {
    python3 -c '
import re
import sys

text = open(sys.argv[1], encoding="utf-8").read()
pattern = re.compile(
    r"after_gc=ScaleReading \{ entries: ([0-9]+), pages: ([0-9]+), "
    r"point_p50_ms: ([0-9.]+), point_p99_ms: ([0-9.]+), range_ms: ([0-9.]+) \}"
)
matches = pattern.findall(text)
if not matches:
    raise SystemExit("after_gc reading not found")
entries, pages, _, p99, _ = matches[-1]
print(p99, int(entries) / int(pages))
' "$1"
}

for run in $(seq "$start_run" "$runs"); do
    before_log="$workdir/run${run}_before_change.log"
    current_log="$workdir/run${run}_current.log"

    echo "Run $run/$runs: before-change source at $workdir"
    run_one before "$workdir" "$before_log"
    read -r p99 density < <(read_metrics "$before_log")
    echo "Run $run/$runs: before-change p99=$p99 density=$density"

    run_one current "$workdir" "$current_log"
    read -r p99 density < <(read_metrics "$current_log")
    echo "Run $run/$runs: current p99=$p99 density=$density"
done

python3 -c '
import glob
import re
import sys

before_logs = sorted(glob.glob(sys.argv[1] + "/run*_before_change.log"))
after_logs = sorted(glob.glob(sys.argv[1] + "/run*_current.log"))
pattern = re.compile(
    r"after_gc=ScaleReading \{ entries: ([0-9]+), pages: ([0-9]+), "
    r"point_p50_ms: ([0-9.]+), point_p99_ms: ([0-9.]+), range_ms: ([0-9.]+) \}"
)

def read_metrics(path):
    text = open(path, encoding="utf-8").read()
    matches = pattern.findall(text)
    if not matches:
        return None
    entries, pages, p50, p99, range_ms = matches[-1]
    return {
        "entries": float(entries),
        "pages": float(pages),
        "p50": float(p50),
        "p99": float(p99),
        "range": float(range_ms),
        "density": int(entries) / int(pages),
    }

def median(values):
    values = sorted(values)
    n = len(values)
    return values[n // 2] if n % 2 else (values[n // 2 - 1] + values[n // 2]) / 2

before = [m for m in (read_metrics(path) for path in before_logs) if m is not None]
after = [m for m in (read_metrics(path) for path in after_logs) if m is not None]
if not before or not after:
    raise SystemExit("complete before/after readings are required")
for label, metrics in [("Before change", before), ("Current", after)]:
    entries_med = median([m["entries"] for m in metrics])
    pages_med = median([m["pages"] for m in metrics])
    p50_med = median([m["p50"] for m in metrics])
    p99_med = median([m["p99"] for m in metrics])
    range_med = median([m["range"] for m in metrics])
    density_med = median([m["density"] for m in metrics])
    print(
        f"{label} median: entries={entries_med:.0f}, pages={pages_med:.0f}, "
        f"p50={p50_med:.6f}ms, p99={p99_med:.6f}ms, "
        f"range={range_med:.6f}ms, density={density_med:.6f}"
    )
before_p50 = median([m["p50"] for m in before])
after_p50 = median([m["p50"] for m in after])
before_p99 = median([m["p99"] for m in before])
after_p99 = median([m["p99"] for m in after])
before_density = median([m["density"] for m in before])
after_density = median([m["density"] for m in after])
print(f"p50 gate ratio: {after_p50 / before_p50:.3f}x")
print(f"p99 reference ratio: {after_p99 / before_p99:.3f}x")
print(f"density ratio: {after_density / before_density:.3f}x")
if after_p50 > before_p50 * 1.2:
    raise SystemExit("p50 regression exceeds 1.2x")
if after_density < before_density * 0.9:
    raise SystemExit("post-GC density is below 0.9x of the before-change density")
' "$workdir"
