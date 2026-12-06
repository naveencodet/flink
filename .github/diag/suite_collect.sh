#!/usr/bin/env bash
# FLINK-40789 tracking (fork only, do not upstream). Keeps, from one whole flink-runtime suite run,
# everything about the rescale timeline test JVMs: their full Flink log, the scheduler and slot
# events, and their GC log. Usage: suite_collect.sh <raw-dir> <out-dir>
raw=$1
out=$2
events='Starting allocation of slot|Receive slot request|Establish JobManager connection|Offer reserved slots|slot offers from TaskExecutor|Transitioning from|resources are met|Transition from state|Registering TaskManager|Try to register|Resolved JobManager address|Successful registration at job manager'
mkdir -p "$out/logs-1" "$out/gc-1"
# TestLoggerExtension writes "Test <class>.<method> is running." on a continuation line without the
# timestamp and pid, so the pid comes from the last prefixed line before it.
pids=$(awk '/^[0-9]+ [0-9]+ \[/ {pid = $2} /^Test org\.apache\.flink\.runtime\.scheduler\.adaptive\.timeline\.RescaleTimeline/ {print pid}' "$raw"/logs/mvn-*.log 2>/dev/null | sort -u)
echo "rescale timeline JVMs: $pids"
for p in $pids; do
  awk -v p="$p" '$2 == p' "$raw"/logs/mvn-*.log | sort -s -n -k1,1 > "$out/logs-1/rescale-$p.log"
  grep -E "$events" "$out/logs-1/rescale-$p.log" | gzip > "$out/logs-1/jvm-$p.log.events.gz"
  gzip -f "$out/logs-1/rescale-$p.log"
  [ -f "$raw/gc/jvm-$p.log" ] && gzip -c "$raw/gc/jvm-$p.log" > "$out/gc-1/jvm-$p.gc.log.gz"
done
echo "explicit GCs in rescale JVMs: $(for p in $pids; do [ -f "$raw/gc/jvm-$p.log" ] && grep -c 'Pause Full (System.gc())' "$raw/gc/jvm-$p.log"; done | awk '{s+=$1} END {print s+0}')"
echo "test JVMs with a GC log: $(ls "$raw"/gc/jvm-*.log 2>/dev/null | wc -l | xargs)"
