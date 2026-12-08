#!/usr/bin/env bash
################################################################################
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
################################################################################

# DEBUG ONLY (FLINK-41696 investigation, never to be merged).
# Runs the RocksDB memory control job many times on one machine, each on a fresh cluster, with
# Flink's default WriteBufferManager (allowStall=false) in every iteration:
#   pN - exactly the settings and metrics of test_rocksdb_state_memory_control.sh, with the source
#        sleeping N ms after each record (the test uses 1 ms). Nothing else runs during the job.
#   iN - the same load, instrumented: all RocksDB memory metrics every 200 ms, RocksDB INFO log,
#        TaskManager GC log, per-second disk and CPU samples.
# The arm order is rotated per shard, and the disk speed test runs only after all iterations.

source "$(dirname "$0")"/common.sh

ROCKSDB_LOG_LEVEL=HEADER_LEVEL
# start_cluster calls this; the instrumented arms need INFO_LEVEL for flush events
function reset_rocksdb_log_level {
  set_config_key "state.backend.rocksdb.log.level" "$ROCKSDB_LOG_LEVEL"
}

ARM_LIST=(${ARMS:-p1 p2 p3 p4 p5 i1 i3 i5 p1 p2 p3 p4 p5})
OFFSET=$(( (${E2E_DIAG_SHARD:-1} - 1) * 2 % ${#ARM_LIST[@]} ))
ARM_ORDER=("${ARM_LIST[@]:OFFSET}" "${ARM_LIST[@]:0:OFFSET}")
LIMIT=200000000
PARALLELISM=2
OUT_DIR="${DEBUG_FILES_OUTPUT_DIR:-$TEST_DATA_DIR}/rocksdb-diag"
mkdir -p "$OUT_DIR"
TEST_PROGRAM_JAR=${END_TO_END_DIR}/flink-rocksdb-state-memory-control-test/target/RocksDBStateMemoryControlTestProgram.jar

TEST_METRICS="size-all-mem-tables cur-size-active-mem-table num-immutable-mem-table block-cache-usage estimate-table-readers-mem"
DIAG_METRICS="block-cache-usage block-cache-pinned-usage block-cache-capacity size-all-mem-tables cur-size-all-mem-tables cur-size-active-mem-table num-immutable-mem-table mem-table-flush-pending num-running-flushes num-running-compactions compaction-pending estimate-table-readers-mem is-write-stopped actual-delayed-write-rate"

function machine_info() {
  echo "### machine"
  echo "shard: ${E2E_DIAG_SHARD:-?} arm order: ${ARM_ORDER[*]}"
  echo "nproc: $(nproc)"
  lscpu | grep -E "Model name|^CPU\(s\)|Thread|MHz"
  free -m
  echo -n "azure vmSize: "
  curl -s -m 2 -H Metadata:true "http://169.254.169.254/metadata/instance/compute/vmSize?api-version=2021-02-01&format=text" || echo "n/a"
  echo
  java -version 2>&1 | head -1
  findmnt -T "$TEST_DATA_DIR" || true
  lsblk -d -o NAME,ROTA,SIZE,MODEL || true
}

function disk_speed() {
  echo "### disk write test after all iterations: 512MB direct I/O"
  dd if=/dev/zero of="$TEST_DATA_DIR/ddtest" bs=1M count=512 oflag=direct 2>&1 | tail -1
  echo "### disk write test after all iterations: 2GB buffered + fdatasync"
  dd if=/dev/zero of="$TEST_DATA_DIR/ddtest" bs=1M count=2048 conv=fdatasync 2>&1 | tail -1
  rm -f "$TEST_DATA_DIR/ddtest"
}

# device, sectors written, ms spent doing I/O
function disk_snapshot() {
  awk '$3 ~ /^(sd[a-z]+|nvme[0-9]+n[0-9]+|vd[a-z]+)$/ { print $3, $10, $13 }' /proc/diskstats
}

function disk_delta() {
  local before=$1 after=$2 seconds=$3
  awk -v s="$seconds" 'NR == FNR { w[$1] = $2; t[$1] = $3; next }
    ($1 in w) && $2 > w[$1] { printf "%s:%.0fMBps/util%.0f%% ", $1, ($2 - w[$1]) * 512 / 1e6 / s, ($3 - t[$1]) / 10 / s }' "$before" "$after"
}

# per-second samples of the busiest device: peak write rate and seconds at >= 90% utilization
function disk_series_summary() {
  awk '{ t = $1
    for (i = 2; i + 2 <= NF; i += 3) {
      d = $i; w = $(i + 1); k = $(i + 2)
      if (d in pw) {
        dt = t - pt; if (dt < 1) dt = 1
        mb = (w - pw[d]) * 512 / 1e6 / dt; u = (k - pk[d]) / 10 / dt
        tot[d] += w - pw[d]; if (mb > mx[d]) mx[d] = mb; if (u >= 90) busy[d]++; n[d]++
      }
      pw[d] = w; pk[d] = k
    }
    pt = t }
    END { best = ""; for (d in tot) if (best == "" || tot[d] > tot[best]) best = d
      if (best != "") printf "%s peak=%.0fMBps busy90=%d/%ds", best, mx[best], busy[best], n[best] }' "$1"
}

function gc_summary() {
  awk '/Pause/ && /ms$/ && !/Concurrent/ { v = $NF; sub(/ms$/, "", v); v += 0; n++; s += v; if (v > m) m = v }
    END { printf "gcPauses=%d gcTotalMs=%.0f gcMaxMs=%.0f", n, s, m }' "$1" 2>/dev/null
}

function tm_logs_oldest_first() {
  # the TM log rotates (.log.2 is older than .log.1, which is older than .log)
  ls "$FLINK_LOG_DIR"/*taskexecutor*.log* \
    | awk '{ n = 0; if (match($0, /\.log\.[0-9]+$/)) n = substr($0, RSTART + 5) + 0; print n "\t" $0 }' \
    | sort -k1,1nr | cut -f2
}

# The test's own measure: block-cache-usage of the window operator's subtask, every Nth sample
function test_peak() {
  tm_logs_oldest_first | xargs grep -h "\.RocksDB test job\.TumblingWindowOperator\.$1\.window-contents\.rocksdb\.block-cache-usage:" \
    | sed 's/.* //' | awk -v e="${2:-1}" '(NR - 1) % e == 0 && $1 + 0 > m { m = $1 + 0 } END { print m + 0 }'
}

# For each sample, per slot (operator subtask index): shared cache values and sums of the
# per-column-family memtable metrics across all states in that slot.
function summarize_iteration() {
  tm_logs_oldest_first | xargs cat | awk '
    /^-- Gauges/ { sample++ }
    /RocksDB test job\..*\.[01]\..*rocksdb[._]/ {
      line = $0
      sub(/.*RocksDB test job\./, "", line)
      split(line, parts, ": ")
      value = parts[2] + 0
      key = parts[1]
      if (match(key, /\.[01]\./) == 0) next
      slot = substr(key, RSTART + 1, 1)
      metric = key
      sub(/.*rocksdb[._]/, "", metric)
      id = sample SUBSEP slot SUBSEP metric
      if (metric ~ /^block-cache/) { v[id] = value } else { v[id] += value }
      samples[sample] = 1
    }
    END {
      printf "%-6s %-4s %9s %9s %9s %9s %6s %6s %6s %6s\n", "sample", "slot", "cacheMB", "pinnedMB", "capMB", "memtblMB", "immut", "flPend", "flRun", "stop"
      for (s = 1; s <= sample; s++) {
        if (!(s in samples)) continue
        for (slot = 0; slot <= 1; slot++) {
          if (!((s SUBSEP slot SUBSEP "block-cache-usage") in v)) continue
          printf "%-6d %-4d %9.1f %9.1f %9.1f %9.1f %6d %6d %6d %6d\n", s, slot,
            v[s, slot, "block-cache-usage"] / 1e6, v[s, slot, "block-cache-pinned-usage"] / 1e6,
            v[s, slot, "block-cache-capacity"] / 1e6, v[s, slot, "size-all-mem-tables"] / 1e6,
            v[s, slot, "num-immutable-mem-table"], v[s, slot, "mem-table-flush-pending"],
            v[s, slot, "num-running-flushes"], v[s, slot, "is-write-stopped"]
        }
      }
    }'
}

# Flushes of all RocksDB instances: count, bytes written and time spent.
function flush_stats() {
  cat "$1"/* 2>/dev/null | awk '
    /"event": "flush_started"/ { n++ }
    /Level-0 flush table #[0-9]+: [0-9]+ bytes/ { match($0, /: [0-9]+ bytes/); bytes += substr($0, RSTART + 2, RLENGTH - 8) + 0 }
    /Flush lasted [0-9]+ microseconds/ { match($0, /Flush lasted [0-9]+/); us = substr($0, RSTART + 13, RLENGTH - 13) + 0; total += us; f++ }
    /Stopping writes/ { stops++ }
    END { printf "flushes=%d flushMBps=%.0f avgFlushMs=%.0f stopMsgs=%d", n, total ? bytes / total : 0, f ? total / f / 1000 : 0, stops }'
}

set_config_key "taskmanager.numberOfTaskSlots" "$PARALLELISM"
set_config_key "taskmanager.memory.process.size" "1184m"
set_config_key "taskmanager.memory.managed.size" "300m"
set_config_key "state.backend.rocksdb.memory.managed" "true"
set_config_key "state.backend.rocksdb.memory.write-buffer-ratio" "0.8"
set_config_key "metrics.fetcher.update-interval" "1000"

machine_info | tee "$OUT_DIR/machine.txt"

# common.sh helpers modify a global "i", so the loop uses its own variable
iter=0
for arm in "${ARM_ORDER[@]}"; do
  iter=$((iter + 1))
  sleep_ms=${arm#?}
  echo "### iteration $iter, arm $arm"
  iter_dir="$OUT_DIR/iteration-$iter-$arm"
  mkdir -p "$iter_dir/rocksdb-logs"
  for m in $DIAG_METRICS; do
    delete_config_key "state.backend.rocksdb.metrics.$m"
  done
  case "$arm" in
    p[0-9]*)
      for m in $TEST_METRICS; do
        set_config_key "state.backend.rocksdb.metrics.$m" "true"
      done
      setup_flink_slf4j_metric_reporter "numRecordsIn,rocksdb.block-cache-usage"
      ROCKSDB_LOG_LEVEL=HEADER_LEVEL
      delete_config_key "state.backend.rocksdb.log.dir"
      delete_config_key "env.java.opts.taskmanager"
      instrumented=false
      ;;
    i[0-9]*)
      metric_name_filter="numRecordsIn"
      for m in $DIAG_METRICS; do
        set_config_key "state.backend.rocksdb.metrics.$m" "true"
        metric_name_filter="$metric_name_filter,rocksdb.$m"
      done
      setup_flink_slf4j_metric_reporter "$metric_name_filter"
      set_config_key "metrics.reporter.slf4j.interval" "200 ms"
      ROCKSDB_LOG_LEVEL=INFO_LEVEL
      set_config_key "state.backend.rocksdb.log.dir" "$iter_dir/rocksdb-logs"
      set_config_key "env.java.opts.taskmanager" "-Xlog:gc:file=$iter_dir/tm-gc.log"
      instrumented=true
      ;;
    *) echo "unknown arm $arm"; exit 1 ;;
  esac
  CHECKPOINT_DIR="$TEST_DATA_DIR/checkpoints-$iter"
  mkdir -p "$CHECKPOINT_DIR"

  start_cluster

  JOB_ID=$("$FLINK_DIR"/bin/flink run -d -p $PARALLELISM "$TEST_PROGRAM_JAR" \
    --environment.parallelism $PARALLELISM \
    --environment.checkpoint_interval 600000 \
    --state_backend rocks \
    --state_backend.checkpoint_directory "file://$CHECKPOINT_DIR" \
    --state_backend.rocks.incremental true \
    --sequence_generator_source.sleep_time "$sleep_ms" \
    --sequence_generator_source.keyspace 1000000 \
    --sequence_generator_source.payload_size 50000 \
    --useValueState true \
    --useListState true \
    --useMapState true \
    --useWindow true \
    --sequence_generator_source.sleep_after_elements 1 | grep "Job has been submitted with JobID" | sed 's/.* //g')

  wait_job_running "$JOB_ID"
  run_start=$(date +%s)
  disk_snapshot > "$iter_dir/disk-before.txt"
  if [ "$instrumented" = true ]; then
    vmstat -n 1 > "$iter_dir/vmstat.txt" &
    vmstat_pid=$!
    ( while :; do printf '%s ' "$(date +%s)"; disk_snapshot | tr '\n' ' '; echo; sleep 1; done ) > "$iter_dir/disk-ts.txt" &
    disk_ts_pid=$!
  fi

  wait_oper_metric_num_in_records TumblingWindowOperator.0 10000 'RocksDB test job'
  run_seconds=$(( $(date +%s) - run_start ))
  disk_snapshot > "$iter_dir/disk-after.txt"
  if [ "$instrumented" = true ]; then
    kill "$vmstat_pid" "$disk_ts_pid" 2>/dev/null
  fi
  cancel_job "$JOB_ID"
  stop_cluster

  peak0=$(test_peak 0); peak1=$(test_peak 1)
  verdict=pass
  if [ "$peak0" -gt "$LIMIT" ] || [ "$peak1" -gt "$LIMIT" ]; then verdict=FAIL; fi
  if [ "$peak0" -eq 0 ] || [ "$peak1" -eq 0 ]; then verdict=MISSING; fi
  line="RESULT iteration=$iter arm=$arm sleep=${sleep_ms}ms verdict=$verdict time10k=${run_seconds}s rate=$((10000 / run_seconds))/s peak=$((peak0 / 1000000))/$((peak1 / 1000000))MB disk $(disk_delta "$iter_dir/disk-before.txt" "$iter_dir/disk-after.txt" "$run_seconds")"
  if [ "$instrumented" = true ]; then
    summarize_iteration > "$iter_dir/summary.txt"
    extra=$(awk 'NR > 1 { if ($6 > t[$2]) t[$2] = $6; if ($7 > q[$2]) q[$2] = $7; if ($10 > z[$2]) z[$2] = $10 }
      END { printf "memtables=%.0f/%.0fMB immutable=%d/%d writeStopped=%d/%d", t[0], t[1], q[0], q[1], z[0], z[1] }' "$iter_dir/summary.txt")
    cpu=$(awk 'NR > 3 { n++; us += $13; sy += $14; wa += $16 } END { if (n) printf "us=%.0f sy=%.0f wa=%.0f", us / n, sy / n, wa / n }' "$iter_dir/vmstat.txt")
    line="$line | peakAt1s=$(( $(test_peak 0 5) / 1000000 ))/$(( $(test_peak 1 5) / 1000000 ))MB $extra | $(flush_stats "$iter_dir/rocksdb-logs") | $(disk_series_summary "$iter_dir/disk-ts.txt") | cpu $cpu | $(gc_summary "$iter_dir/tm-gc.log")"
  fi
  echo "$line" | tee -a "$OUT_DIR/results.txt"

  mkdir -p "$iter_dir/flink-logs"
  mv "$FLINK_LOG_DIR"/* "$iter_dir/flink-logs/" 2>/dev/null
  rm -rf "$CHECKPOINT_DIR"
done

disk_speed | tee -a "$OUT_DIR/machine.txt"
echo "### all iterations"
cat "$OUT_DIR/results.txt"
