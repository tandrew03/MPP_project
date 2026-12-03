#!/usr/bin/env bash
set -euo pipefail

mode=${2:---quick}
if [[ $# -lt 1 || $# -gt 2 || ( "$mode" != --quick && "$mode" != --full ) ]]; then
    printf 'Usage: bash run_experiments.sh windows.txt [--quick|--full]\n' >&2
    exit 2
fi

manifest=$1
if [[ ! -s "$manifest" ]]; then
    printf 'Expected a nonempty audio manifest at %s\n' "$manifest" >&2
    exit 2
fi
manifest=$(realpath -- "$manifest")
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

build_dir=$(mktemp -d)
trap 'rm -rf -- "$build_dir"' EXIT
results=$(mktemp -d "$PWD/mpp_clean_XXXXXX")
printf 'Results folder: %s\n' "$results"

# Build into a fresh directory so old class files cannot affect the run.
javac -d "$build_dir" Scheduler.java WorkDeque.java SchedulerTests.java \
    Benchmark.java OfflineBenchmark.java
java -cp "$build_dir" Benchmark test | tee "$results/correctness.txt"

: "${MPP_ACOUSTIC_ROOT:?Set MPP_ACOUSTIC_ROOT to the acoustic project directory}"
export MPP_PYTHON="${MPP_PYTHON:-python3}"

policies=(FIFO ROUND_ROBIN STEAL)
deadline_ms=3000

run_audio(){
    local policy=$1 workers=$2 rate=$3 requests=$4 name=$5
    local run="$results/$name"
    printf '\nReal audio | %s | %s workers | %s requests/s\n' "$policy" "$workers" "$rate"
    if ! java "-Xlog:gc:file=${run}.gc.log:uptimemillis" \
        -cp "$build_dir" OfflineBenchmark "$policy" "$workers" "$rate" "$requests" \
        "$deadline_ms" "$manifest" acoustic_handler.py "$run" \
        2>"${run}.stderr.log" | tee "${run}.summary.csv"; then
        printf 'Trial failed. See %s\n' "${run}.stderr.log" >&2
        tail -n 25 -- "${run}.stderr.log" >&2
        return 1
    fi
}

# Verify that Java can start Python and complete requests before running the matrix.
run_audio FIFO 1 0.5 5 smoke
trace="$results/smoke/durations_us.txt"
replay_requests=5
replay_warmup=2

if [[ "$mode" == --full ]]; then
    # Use the same worker counts and arrival rates as the earlier clean run.
    for config in '1 0.25' '1 0.5' '2 0.25'; do
        read -r workers rate <<< "$config"
        for policy in "${policies[@]}"; do
            run_audio "$policy" "$workers" "$rate" 100 "${policy}_${workers}w_${rate}rps"
        done
    done
    trace="$results/FIFO_1w_0.25rps/durations_us.txt"
    replay_requests=100
    replay_warmup=5
else
    for policy in "${policies[@]}"; do
        run_audio "$policy" 2 0.5 5 "${policy}_2w_0.5rps"
    done
fi

# Use one measured duration file and one seed for all three replay runs.
if [[ ! -s "$trace" ]]; then
    printf 'Missing service-time samples at %s\n' "$trace" >&2
    exit 1
fi
for policy in "${policies[@]}"; do
    printf '\nNested replay | %s\n' "$policy"
    java "-Dmpp.requests=$replay_requests" "-Dmpp.warmup=$replay_warmup" \
        "-Dmpp.deadlineMs=$deadline_ms" "-Xlog:gc:file=$results/replay_${policy}.gc.log:uptimemillis" \
        -cp "$build_dir" Benchmark "$policy" 2 nested 0.5 "$trace" 42 |
        tee "$results/replay_${policy}.csv"
done

printf '\nFinished. Results: %s\n' "$results"
