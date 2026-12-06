#!/usr/bin/env bash
# FLINK-40789 cooldown diagnostics (fork only, do not upstream): reduces one iteration.
# Keeps, for each rescale timeline JVM, the full Flink log, the scheduler/rescale/test events,
# the GC and safepoint log lines and 10 ms JVM buckets, plus the start and end of every test.
# Usage: cooldown_collect.sh <iteration> <raw-dir> <out-dir>
set -u
i=$1
raw=$2
out=$3
here=$(cd "$(dirname "$0")" && pwd)
events='RESDIAG|Transitioning from|Transition from state|OnChange event received|Updated rescale is|Merge the current non-terminated|Attempt [0-9]+ of|switched from state|resources are met|slot offers from TaskExecutor'
mkdir -p "$out/logs-$i" "$out/jvm-$i" "$out/gc-$i"

awk '/^[0-9]+ [0-9]+ \[/{t=$1; p=$2; next} /^Test .*(is running\.|successfully run\.|failed with:)/{print t, p, $0}' \
  "$raw"/logs/mvn-*.log 2>/dev/null | gzip > "$out/test-index-$i.txt.gz"

pids=$(grep -h "RescaleTimelineITCaseBase - RESDIAG cluster started" "$raw"/logs/mvn-*.log 2>/dev/null | awk '{print $2}' | sort -u)
echo "iteration $i rescale JVMs: $(echo $pids)"
for p in $pids; do
  awk -v p="$p" '/^[0-9]+ [0-9]+ \[/{cur=$2} cur==p' "$raw"/logs/mvn-*.log > "$out/logs-$i/rescale-$p.log"
  grep -E "$events" "$out/logs-$i/rescale-$p.log" | gzip > "$out/logs-$i/jvm-$p.log.events.gz"
  gzip -f "$out/logs-$i/rescale-$p.log"
  if [ -f "$raw/gc/jvm-$p.log" ]; then
    grep -E '\]\[(gc|safepoint)' "$raw/gc/jvm-$p.log" | gzip > "$out/gc-$i/jvm-$p.gc.log.gz"
  fi
done
gc_logs=$(for p in $pids; do [ -f "$raw/gc/jvm-$p.log" ] && echo "$raw/gc/jvm-$p.log"; done)
if [ -n "$gc_logs" ]; then
  python3 "$here/jvmlog_bucket.py" "$out/jvm-$i/buckets.csv" $gc_logs && gzip -f "$out/jvm-$i/buckets.csv"
fi
grep -h -E '\]\[gc[^]]*\] GC\([0-9]+\) Pause' "$raw"/gc/jvm-*.log 2>/dev/null | gzip > "$out/gc-$i/all-pauses.txt.gz"
ev() { gzip -dc "$out"/logs-$i/*.events.gz 2>/dev/null; }
echo "scenarios: $(ev | grep -c 'RESDIAG cd scenario-done') closed by cooldown: $(ev | grep -c 'closedByCooldown=true') retries: $(ev | grep -c 'Attempt [0-9]* of [0-9]*: the executing cooldown')"
rm -rf "$raw"
