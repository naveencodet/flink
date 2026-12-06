#!/usr/bin/env bash
# FLINK-40789 diagnostics (fork only, do not upstream): reduces one iteration of the CI-like run.
# Keeps everything about the rescale timeline JVMs (full Flink log, slot/scheduler events, raw GC
# and safepoint log lines, 10 ms JVM buckets, JFR), the start/end of every test in every JVM, and
# the GC pause lines of every JVM. Deletes the rest.
# Usage: cilike_collect.sh <iteration> <raw-dir> <out-dir>
set -u
i=$1
raw=$2
out=$3
here=$(cd "$(dirname "$0")" && pwd)
events='RESDIAG|RETRY:|Starting allocation of slot|Receive slot request|Establish JobManager connection|Offer reserved slots|slot offers from TaskExecutor|Transitioning from|resources are met|Transition from state|Registering TaskManager|Try to register|Resolved JobManager address|Successful registration at job manager|Registration at|Start job leader service|User file cache|Connecting to ResourceManager|Starting TaskManager with ResourceID'
mkdir -p "$out/logs-$i" "$out/jvm-$i" "$out/gc-$i" "$out/jfr-$i"

# Start and end of every test, with the epoch ms and pid of the log line that precedes it.
awk '/^[0-9]+ [0-9]+ \[/{t=$1; p=$2; next} /^Test .*(is running\.|successfully run\.|failed with:)/{print t, p, $0}' \
  "$raw"/logs/mvn-*.log 2>/dev/null | gzip > "$out/test-index-$i.txt.gz"

pids=$(grep -h "RescaleTimelineWarmUpExtension - RESDIAG warm-up" "$raw"/logs/mvn-*.log 2>/dev/null | awk '{print $2}' | sort -u)
echo "iteration $i rescale JVMs: $(echo $pids)"
for p in $pids; do
  awk -v p="$p" '/^[0-9]+ [0-9]+ \[/{cur=$2} cur==p' "$raw"/logs/mvn-*.log > "$out/logs-$i/rescale-$p.log"
  grep -E "$events" "$out/logs-$i/rescale-$p.log" | gzip > "$out/logs-$i/jvm-$p.log.events.gz"
  gzip -f "$out/logs-$i/rescale-$p.log"
  if [ -f "$raw/gc/jvm-$p.log" ]; then
    grep -E '\]\[(gc|safepoint)' "$raw/gc/jvm-$p.log" | gzip > "$out/gc-$i/jvm-$p.gc.log.gz"
    # JIT compilations of Java serialization code (the RPC path when invocations are serialized)
    grep -E '\]\[jit,compilation' "$raw/gc/jvm-$p.log" | grep -E 'java\.io\.(Object|ClassCache|SerialCallbackContext)|java\.io\.Bits' \
      | gzip > "$out/gc-$i/jvm-$p.jit-ser.log.gz"
  fi
done
gc_logs=$(for p in $pids; do [ -f "$raw/gc/jvm-$p.log" ] && echo "$raw/gc/jvm-$p.log"; done)
if [ -n "$gc_logs" ]; then
  python3 "$here/jvmlog_bucket.py" "$out/jvm-$i/buckets.csv" $gc_logs && gzip -f "$out/jvm-$i/buckets.csv"
fi
# GC pause lines of every JVM of the iteration, to see the GC load of the neighbours too.
grep -h -E '\]\[gc[^]]*\] GC\([0-9]+\) Pause' "$raw"/gc/jvm-*.log 2>/dev/null | gzip > "$out/gc-$i/all-pauses.txt.gz"
cp "$raw"/jfr/*.jfr "$out/jfr-$i/" 2>/dev/null
echo "early starts: $(gzip -dc "$out"/logs-$i/*.events.gz 2>/dev/null | grep -c 'resubmit off')"
rm -rf "$raw"
