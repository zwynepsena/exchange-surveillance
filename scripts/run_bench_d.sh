#!/usr/bin/env bash
# Part D benchmark protocol (reports/d/BENCHMARK.md). About 25 minutes.
#
#   scripts/run_bench_d.sh [out-dir]        # default: reports/d/plugged
#
# 1. 3 rounds, books alternating (treemap, array, treemap, array, ...): both JMH modes, 2 forks each
# 2. JMH GC profiler, both books (one fork)
# 3. the engine's start-up replay of the Kafka journal, timed, books alternating (needs Kafka up, no engine running)
#
# Refuses to start on battery or with Low Power Mode on (macOS). Keeps the Mac awake with caffeinate.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${1:-reports/d/plugged}
LOG="$OUT/run.log"

if [[ "$(uname)" == Darwin ]]; then
  pmset -g batt | head -1 | grep -q "AC Power" || { echo "Not on AC power: plug in first."; exit 1; }
  [[ "$(pmset -g | awk '/lowpowermode/ {print $2}')" == 0 ]] || { echo "Low Power Mode is on: turn it off first."; exit 1; }
fi
pgrep -f "com.exchange.engine.kafka.EngineApp" >/dev/null && { echo "An engine is running: stop it first."; exit 1; }
[[ -f data/bench/replay.txt ]] || { echo "data/bench/replay.txt missing: cd sim && uv run python ../scripts/export_bench_commands.py"; exit 1; }

mkdir -p "$OUT/rounds"
exec > >(tee "$LOG") 2>&1
echo "start $(date '+%F %T')"
sysctl -n machdep.cpu.brand_string 2>/dev/null || true
pmset -g batt | head -1 || true
java -version 2>&1 | head -2

caffeinate -i -w $$ &

for r in 1 2 3; do
  for b in treemap array; do
    echo "round $r $b $(date +%T)"
    mvn -q -Pjmh compile exec:exec@jmh \
      -Dbench.args="EngineBenchmark -p book=$b -rf json -rff $OUT/rounds/r$r-$b.json" > "$OUT/rounds/r$r-$b.log" 2>&1
  done
done

echo "gc profile $(date +%T)"
mvn -q -Pjmh compile exec:exec@jmh \
  -Dbench.args="EngineBenchmark.throughput -f 1 -prof gc -rf json -rff $OUT/gc-profile.json" > "$OUT/gc-profile.log" 2>&1

echo "journal replay $(date +%T)"
if docker exec kafka true 2>/dev/null; then
  mvn -q compile
  CP="$(mvn -q dependency:build-classpath -Dmdep.outputFile=/dev/stdout):target/classes"
  for b in treemap array treemap array treemap array; do
    L="$OUT/replay-$b-$(date +%s).log"
    ORDER_BOOK=$b java -cp "$CP" com.exchange.engine.kafka.EngineApp > "$L" 2>&1 &
    PID=$!
    until grep -qE "Replay finished|Exception" "$L"; do sleep 0.2; done
    kill $PID; wait $PID 2>/dev/null || true
    python3 - "$L" "$b" <<'EOF'
import sys, re, datetime
t, n = {}, 0
for line in open(sys.argv[1]):
    m = re.match(r"(\d\d:\d\d:\d\d\.\d+).*Replay (starting|finished)", line)
    if m: t[m.group(2)] = datetime.datetime.strptime(m.group(1), "%H:%M:%S.%f")
    m = re.search(r"Replay starting: (\d+)", line)
    if m: n = int(m.group(1))
d = (t["finished"] - t["starting"]).total_seconds()
print(f"replay {sys.argv[2]:8s} {n} commands {d:.2f} s {n / d / 1e3:.0f} k/s")
EOF
  done
else
  echo "Kafka not running: journal replay skipped"
fi
echo "done $(date '+%F %T')"
