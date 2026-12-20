#!/usr/bin/env bash
# Frozen baseline command for PostgresQueueService.
# Baseline commit: 625fc89c59fbd908801a4f7a1908b08e31216bf1
# One run prints the LoadHarness summary line and a proof line.
# --repeat N runs a fresh JVM N times and prints median and range.
# Each log starts with the commit that was checked out for that run.
#
# Usage:
#   scripts/bench.sh [--repeat N] [producers consumers perProducer queueCount]
# Defaults: 4 4 20 2, pool 16, deadline 180s.
# BENCH_POOL and BENCH_DEADLINE override the pool and the deadline cap.
set -euo pipefail

cd "$(dirname "$0")/.."

repeat=1
if [[ "${1:-}" == "--repeat" ]]; then
  repeat="$2"
  shift 2
fi

producers="${1:-4}"
consumers="${2:-4}"
per_producer="${3:-20}"
queue_count="${4:-2}"
pool="${BENCH_POOL:-16}"
deadline="${BENCH_DEADLINE:-180}"

mvn -q -DskipTests compile
mvn -q -DincludeScope=runtime dependency:build-classpath -Dmdep.outputFile=target/cp.txt
cp="target/classes:$(cat target/cp.txt)"

mkdir -p bench-runs
stamp="$(date +%Y%m%d-%H%M%S)"
log="bench-runs/${stamp}-p${producers}-c${consumers}-n${per_producer}-q${queue_count}-pool${pool}.log"
commit="$(git rev-parse HEAD)"

{
  echo "commit=${commit}"
  if git diff --quiet && git diff --cached --quiet && [[ -z "$(git ls-files --others --exclude-standard -- src scripts)" ]]; then
    echo "workingTree=clean"
  else
    echo "workingTree=dirty"
  fi
} | tee "$log"

failed=0
for ((run = 1; run <= repeat; run++)); do
  echo "run=${run}" | tee -a "$log"
  if ! java -cp "$cp" queue.LoadHarness \
      "$producers" "$consumers" "$per_producer" "$queue_count" "$pool" "$deadline" \
      | tee -a "$log"; then
    failed=1
  fi
done

echo "log=${log}"

if [[ "$repeat" -gt 1 ]]; then
  python3 - "$log" <<'PY'
import statistics
import sys

keys = [
    "wallMs",
    "enqueueOpsPerSec",
    "ackOpsPerSec",
    "enqueueP50Ms",
    "enqueueP95Ms",
    "enqueueP99Ms",
    "dequeueP50Ms",
    "dequeueP95Ms",
    "dequeueP99Ms",
    "ackP50Ms",
    "ackP95Ms",
    "ackP99Ms",
    "claimP50Ms",
    "claimP95Ms",
    "claimP99Ms",
    "errors",
    "missing",
    "duplicates",
    "enqueued",
    "acked",
    "emptyDequeues",
    "dequeueCalls",
]

rows = []
phase = ""
with open(sys.argv[1], encoding="utf-8") as handle:
    for line in handle:
        line = line.strip()
        if line.startswith("phase="):
            phase = line.split("=", 1)[1]
            continue
        if phase != "measured" or not line.startswith("enqueued="):
            continue
        item = {}
        for token in line.split():
            if "=" not in token:
                continue
            key, value = token.split("=", 1)
            item[key] = value
        rows.append(item)

print(f"repeats={len(rows)}")
if len(rows) < 5:
    print("repeat_warning=fewer_than_5")

def numbers(key):
    values = []
    for row in rows:
        raw = row.get(key, "na")
        if raw == "na":
            continue
        values.append(float(raw))
    return values

for key in keys:
    values = numbers(key)
    if not values:
        print(f"summary {key}=na")
        continue
    ordered = sorted(values)
    mid = statistics.median(ordered)
    print(f"summary {key} median={mid:.2f} min={ordered[0]:.2f} max={ordered[-1]:.2f} n={len(ordered)}")
PY
fi

exit "$failed"
