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
# Runs the RocksDB memory control job several times on the same machine, each on a fresh
# cluster, with allowStall=false (Flink's default) and these variants:
#   sN      - the settings of test_rocksdb_state_memory_control.sh, but the source sleeps N ms
#             after each record (the test uses 1 ms), so each source emits at most 1000/N per second
#   brokenN - like sN, but with a 4x WriteBufferManager capacity, to check that the memory check
#             still fails when the limit is not enforced
# It records RocksDB memory metrics, flush activity from the RocksDB LOG, disk and CPU usage.

source "$(dirname "$0")"/common.sh

# start_cluster resets the RocksDB log level to HEADER_LEVEL, but flush events need INFO_LEVEL
function reset_rocksdb_log_level {
  set_config_key "state.backend.rocksdb.log.level" "INFO_LEVEL"
}

ARMS=${ARMS:-"s6 s8 s10 s6 s8 broken8"}
PARALLELISM=2
OUT_DIR="${DEBUG_FILES_OUTPUT_DIR:-$TEST_DATA_DIR}/rocksdb-diag"
mkdir -p "$OUT_DIR"
TEST_PROGRAM_JAR=${END_TO_END_DIR}/flink-rocksdb-state-memory-control-test/target/RocksDBStateMemoryControlTestProgram.jar

DIAG_METRICS="block-cache-usage block-cache-pinned-usage block-cache-capacity size-all-mem-tables cur-size-all-mem-tables cur-size-active-mem-table num-immutable-mem-table mem-table-flush-pending num-running-flushes num-running-compactions compaction-pending estimate-table-readers-mem is-write-stopped actual-delayed-write-rate"

function machine_info() {
  echo "### machine"
  echo "nproc: $(nproc)"
  lscpu | grep -E "Model name|^CPU\(s\)|Thread|MHz"
  free -m
  echo -n "azure vmSize: "
  curl -s -m 2 -H Metadata:true "http://169.254.169.254/metadata/instance/compute/vmSize?api-version=2021-02-01&format=text" || echo "n/a"
  echo
  findmnt -T "$TEST_DATA_DIR" || true
  lsblk -d -o NAME,ROTA,SIZE,MODEL || true
  echo "### disk write test: 512MB direct I/O"
  dd if=/dev/zero of="$TEST_DATA_DIR/ddtest" bs=1M count=512 oflag=direct 2>&1 | tail -1
  echo "### disk write test: 2GB buffered + fdatasync"
  dd if=/dev/urandom of="$TEST_DATA_DIR/ddtest" bs=1M count=2048 conv=fdatasync 2>&1 | tail -1
  rm -f "$TEST_DATA_DIR/ddtest"
}

# device, sectors written, ms spent doing I/O
function disk_snapshot() {
  awk '$3 ~ /^(sd[a-z]+|nvme[0-9]+n[0-9]+|vd[a-z]+)$/ { print $3, $10, $13 }' /proc/diskstats
}

function disk_delta() {
  local before=$1 after=$2 seconds=$3
  awk -v s="$seconds" 'NR == FNR { w[$1] = $2; t[$1] = $3; next }
    ($1 in w) && $2 > w[$1] { printf "%s:%.0fMB/%.0fMBps/util%.0f%% ", $1, ($2 - w[$1]) * 512 / 1e6, ($2 - w[$1]) * 512 / 1e6 / s, ($3 - t[$1]) / 10 / s }' "$before" "$after"
}

function io_pressure_total() {
  awk '/^some/ { sub("total=", "", $5); print $5 }' /proc/pressure/io 2>/dev/null || echo 0
}

metric_name_filter="numRecordsIn"
for m in $DIAG_METRICS; do
  set_config_key "state.backend.rocksdb.metrics.$m" "true"
  metric_name_filter="$metric_name_filter,rocksdb.$m"
done

set_config_key "taskmanager.numberOfTaskSlots" "$PARALLELISM"
set_config_key "taskmanager.memory.process.size" "1184m"
set_config_key "taskmanager.memory.managed.size" "300m"
set_config_key "state.backend.rocksdb.memory.managed" "true"
set_config_key "state.backend.rocksdb.memory.write-buffer-ratio" "0.8"
set_config_key "metrics.fetcher.update-interval" "1000"
setup_flink_slf4j_metric_reporter "$metric_name_filter"

machine_info | tee "$OUT_DIR/machine.txt"

function tm_logs_oldest_first() {
  # the TM log rotates (.log.2 is older than .log.1, which is older than .log)
  ls "$FLINK_LOG_DIR"/*taskexecutor*.log* \
    | awk '{ n = 0; if (match($0, /\.log\.[0-9]+$/)) n = substr($0, RSTART + 5) + 0; print n "\t" $0 }' \
    | sort -k1,1nr | cut -f2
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

# Flushes of all RocksDB instances: count, reasons, bytes written and time spent.
function flush_stats() {
  cat "$1"/* 2>/dev/null | awk '
    /"event": "flush_started"/ {
      n++
      if (match($0, /"flush_reason": "[^"]*"/)) { r = substr($0, RSTART + 17, RLENGTH - 18); gsub(/ /, "_", r); reasons[r]++ }
    }
    /Level-0 flush table #[0-9]+: [0-9]+ bytes/ {
      match($0, /: [0-9]+ bytes/); bytes += substr($0, RSTART + 2, RLENGTH - 8) + 0
    }
    /Flush lasted [0-9]+ microseconds/ {
      match($0, /Flush lasted [0-9]+/); us = substr($0, RSTART + 13, RLENGTH - 13) + 0
      total += us; if (us > max) max = us; f++
    }
    /Stopping writes/ { stops++ }
    /Stalling writes/ { stalls++ }
    END {
      printf "flushes=%d flushedMB=%.0f flushMBps=%.0f avgFlushMs=%.0f maxFlushMs=%.0f stopMsgs=%d stallMsgs=%d reasons=",
        n, bytes / 1e6, total ? bytes / total : 0, f ? total / f / 1000 : 0, max / 1000, stops, stalls
      for (r in reasons) printf "%s:%d,", r, reasons[r]
    }'
}

# common.sh helpers modify a global "i", so the loop uses its own variable
iter=0
for arm in $ARMS; do
  iter=$((iter + 1))
  echo "### iteration $iter, arm $arm"
  case "$arm" in
    s[0-9]*) sleep_ms=${arm#s}; factor=1 ;;
    broken[0-9]*) sleep_ms=${arm#broken}; factor=4 ;;
    *) echo "unknown arm $arm"; exit 1 ;;
  esac
  iter_dir="$OUT_DIR/iteration-$iter-$arm"
  mkdir -p "$iter_dir/rocksdb-logs"
  set_config_key "env.java.opts.taskmanager" "-Dflink.debug.wbm.allowStall=false -Dflink.debug.wbm.capacityFactor=$factor"
  set_config_key "state.backend.rocksdb.log.dir" "$iter_dir/rocksdb-logs"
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
  psi_before=$(io_pressure_total)
  vmstat -n 1 > "$iter_dir/vmstat.txt" &
  vmstat_pid=$!
  (
    sleep 20
    tm_pid=$(pgrep -f org.apache.flink.runtime.taskexecutor.TaskManagerRunner | head -1)
    ps -L -o comm= -p "$tm_pid" | grep -i rocksdb | sort | uniq -c | awk '{ printf "%s=%s ", $2, $1 }'
  ) > "$iter_dir/rocksdb-threads.txt" 2>&1 &
  threads_pid=$!

  wait_oper_metric_num_in_records TumblingWindowOperator.0 10000 'RocksDB test job'
  run_seconds=$(( $(date +%s) - run_start ))
  disk_snapshot > "$iter_dir/disk-after.txt"
  psi_after=$(io_pressure_total)
  kill "$vmstat_pid" 2>/dev/null
  wait "$threads_pid" 2>/dev/null
  cancel_job "$JOB_ID"
  stop_cluster

  summarize_iteration > "$iter_dir/summary.txt"
  peaks=$(awk 'NR > 1 { if ($3 > m[$2]) m[$2] = $3; if ($6 > t[$2]) t[$2] = $6; if ($7 > q[$2]) q[$2] = $7; if ($10 > z[$2]) z[$2] = $10 }
    END { printf "cache=%.0f/%.0fMB memtables=%.0f/%.0fMB immutable=%d/%d writeStopped=%d/%d", m[0], m[1], t[0], t[1], q[0], q[1], z[0], z[1] }' "$iter_dir/summary.txt")
  cpu=$(awk 'NR > 3 { n++; us += $13; sy += $14; wa += $16; bo += $10; if ($2 > b) b = $2 }
    END { if (n) printf "us=%.0f sy=%.0f wa=%.0f bo=%.0fMBps maxBlocked=%d", us / n, sy / n, wa / n, bo / n / 1024, b }' "$iter_dir/vmstat.txt")
  disk=$(disk_delta "$iter_dir/disk-before.txt" "$iter_dir/disk-after.txt" "$run_seconds")
  io_pressure=$(awk -v a="$psi_after" -v b="$psi_before" -v s="$run_seconds" 'BEGIN { printf "%.0f%%", (a - b) / 1e4 / s }')
  wbm=$(grep -h "DEBUG FLINK-41696" "$FLINK_LOG_DIR"/*taskexecutor*.log* | sed 's/.*capacity/capacity/' | sort -u | tr '\n' ' ')
  echo "RESULT iteration=$iter arm=$arm time10k=${run_seconds}s rate=$((10000 / run_seconds))/s $peaks | $(flush_stats "$iter_dir/rocksdb-logs") | disk $disk ioPressure=$io_pressure | cpu $cpu | threads $(cat "$iter_dir/rocksdb-threads.txt") | $wbm" \
    | tee -a "$OUT_DIR/results.txt"

  mkdir -p "$iter_dir/flink-logs"
  mv "$FLINK_LOG_DIR"/* "$iter_dir/flink-logs/" 2>/dev/null
  rm -rf "$CHECKPOINT_DIR"
done

echo "### all iterations"
cat "$OUT_DIR/results.txt"
