#!/usr/bin/env bash
# Run whole clusters under random faults, one seed after the other, and check
# that nothing confirmed is lost. Needs Linux, FUSE and root.
#
#   bench/faults.sh [FIRST_SEED] [RUNS] [SECONDS]
#
# JOBS=N          runs at the same time (1)
# REPLICAS=N      check N more times, each with another storage server down (4)
# BUSY=1          replicas have to catch up while the workers go on
# RESULTS=DIR     where reports go (target/faults)
#
# A seed decides which faults happen, but not how the processes react, so a
# failure may need several runs to show again. Each failed run keeps its data
# and the logs of all processes, and its report says where. THREEFS_FAULT_KEEP=1
# keeps them always. load.log lists slow operations with times as in events.log.
set -euo pipefail
cd "$(dirname "$0")/.."
first=${1:-1} runs=${2:-20} seconds=${3:-300}
results=${RESULTS:-$PWD/target/faults}
mkdir -p "$results"

program=$(cargo test --release --locked -p threefs-cli --all-features --test faults \
    --no-run --message-format=json |
    sed -n 's/.*"executable":"\([^"]*\/faults-[^"]*\)".*/\1/p')
export THREEFS_FAULT_SECONDS=$seconds THREEFS_FAULT_REPLICAS=${REPLICAS:-4}
export THREEFS_FAULT_BUSY=${BUSY:-0} program results

one() {
    report=$results/seed-$1.log
    if (cd crates/threefs-cli &&
        THREEFS_FAULT_SEED=$1 "$program" nothing_confirmed --nocapture) >"$report" 2>&1; then
        echo "seed $1 passed: $(grep -E ' faults, ' "$report")"
    else
        echo "seed $1 FAILED: $report"
        return 1
    fi
}
export -f one
seq "$first" $((first + runs - 1)) | xargs -P "${JOBS:-1}" -I{} bash -c 'one {}'
