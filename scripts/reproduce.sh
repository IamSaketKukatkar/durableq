#!/usr/bin/env bash
# Re-run every number quoted in the README. Results land in docs/results/.
# Takes about 35 minutes on a 10-core laptop. Run it on an otherwise idle
# machine: the benchmark comes first so nothing else is competing with it.
set -uo pipefail
cd "$(dirname "$0")/.."
out=docs/results
mkdir -p "$out"

# 1. Throughput and latency with 1, 4 and 8 worker processes.
durableq bench --jobs 20000 --workers 1,4,8 --work-ms 0,5 --synchronous normal \
  --out "$out/bench-normal.json" | tee "$out/bench-normal.txt"
durableq bench --jobs 20000 --workers 1,4,8 --work-ms 0 --synchronous full \
  --out "$out/bench-full.json" | tee "$out/bench-full.txt"

# 2. Deterministic simulation: the correct queue, then each planted bug.
durableq chaos --sim --seeds 10000 --out "$out/sim-correct.json" | tee "$out/sim-correct.txt"
for bug in claim-no-txn ack-no-fence lease-never-expires; do
  durableq chaos --sim --seeds 2000 --bug "$bug" \
    --out "$out/sim-bug-$bug.json" | tee "$out/sim-bug-$bug.txt"
done

# 3. Real worker processes, really killed (SIGKILL) and frozen (SIGSTOP).
durableq chaos --runs 40 --seed 1 --out "$out/chaos-correct.json" | tee "$out/chaos-correct.txt"
# Same, with the portable pause method that Windows uses.
durableq chaos --runs 5 --seed 500 --pause-mode stall \
  --out "$out/chaos-correct-stall.json" | tee "$out/chaos-correct-stall.txt"
for bug in claim-no-txn ack-no-fence lease-never-expires; do
  durableq chaos --runs 10 --seed 1000 --bug "$bug" \
    --out "$out/chaos-bug-$bug.json" | tee "$out/chaos-bug-$bug.txt"
done
echo "all done"
