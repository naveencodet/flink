#!/usr/bin/env python3
"""Whole-system sampler for FLINK-40789 diagnostics (fork only, do not upstream).

Writes CSV records with epoch-millisecond timestamps so they line up with the Flink logs:
  S,<t_ms>,<procs_running>,<procs_blocked>,<ctxt>,<psi_cpu_some_us>,<psi_cpu_full_us>,
    <cpuN_run_ns>,<cpuN_wait_ns>,<cpuN_slices> ... per CPU            every 10 ms
  J,<t_ms>,<cpuN_user+nice+sys jiffies>,<cpuN_idle+iowait>,<cpuN_steal> ... per CPU  every 100 ms
  M,<t_ms>,<mem_avail_kb>,<psi_mem_some_us>,<psi_io_some_us>,<disk_sectors_rd>,
    <disk_sectors_wr>,<disk_io_ms>,<net_rx_bytes>,<net_tx_bytes>                 every 100 ms
  P,<t_ms>,<pid>,<kind>,<utime+stime ticks>,<threads>,<vol_ctxt>,<nonvol_ctxt>,
    <threads_run_ns>,<threads_runq_wait_ns>,<jit_run_ns>,<gc_run_ns>,<vm_run_ns>  every 250 ms
    (jit = compiler threads, gc = GC/G1 threads, vm = VM Thread; JVMs found every 250 ms)
  X,<t_ms>,<sampler_cpu_ms>,<late_ticks>                                           every 1 s
Usage: sysmon.py <out.csv>   (stops on SIGTERM)
"""
import os
import signal
import sys
import time

out = open(sys.argv[1], "w", buffering=1 << 20)
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)


def read(path):
    try:
        with open(path, "rb") as f:
            return f.read().decode("ascii", "replace")
    except OSError:
        return ""


def psi(path):
    for line in read(path).splitlines():
        if line.startswith("some"):
            some = line.rsplit("total=", 1)[1]
        elif line.startswith("full"):
            return some, line.rsplit("total=", 1)[1]
    return "", ""


def proc_stat():
    running_, blocked, ctxt, cores = "", "", "", []
    for line in read("/proc/stat").splitlines():
        if line.startswith("cpu") and line[3] != " ":
            f = line.split()
            busy = int(f[1]) + int(f[2]) + int(f[3]) + int(f[6]) + int(f[7])
            idle = int(f[4]) + int(f[5])
            cores.append("%d,%d,%s" % (busy, idle, f[8] if len(f) > 8 else "0"))
        elif line.startswith("procs_running"):
            running_ = line.split()[1]
        elif line.startswith("procs_blocked"):
            blocked = line.split()[1]
        elif line.startswith("ctxt"):
            ctxt = line.split()[1]
    return running_, blocked, ctxt, cores


def schedstat():
    cores = []
    for line in read("/proc/schedstat").splitlines():
        if line.startswith("cpu"):
            f = line.split()
            # cpuN yld_count legacy sched_count sched_goidle ttwu_count ttwu_local run_ns wait_ns slices
            cores.append("%s,%s,%s" % (f[7], f[8], f[9]) if len(f) > 9 else ",,")
    return cores


def disk_net():
    rd = wr = io = 0
    for line in read("/proc/diskstats").splitlines():
        f = line.split()
        if len(f) > 12 and not f[2].startswith(("loop", "ram", "dm-")) and not f[2][-1].isdigit():
            rd += int(f[5])
            wr += int(f[9])
            io += int(f[12])
    rx = tx = 0
    for line in read("/proc/net/dev").splitlines()[2:]:
        name, data = line.split(":", 1)
        f = data.split()
        rx += int(f[0])
        tx += int(f[8])
    return rd, wr, io, rx, tx


def mem_avail():
    for line in read("/proc/meminfo").splitlines():
        if line.startswith("MemAvailable"):
            return line.split()[1]
    return ""


def find_java():
    found = {}
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        cmd = read("/proc/%s/cmdline" % pid)
        if "java" not in cmd:
            continue
        if "surefire" in cmd:
            found[pid] = "testjvm"
        elif "plexus-classworlds" in cmd or "maven" in cmd:
            found[pid] = "maven"
        else:
            found[pid] = "java"
    return found


def proc_sample(pid):
    stat = read("/proc/%s/stat" % pid)
    if not stat:
        return None
    f = stat[stat.rfind(")") + 2:].split()
    ticks = int(f[11]) + int(f[12])
    threads = f[17]
    vol = nonvol = ""
    for line in read("/proc/%s/status" % pid).splitlines():
        if line.startswith("voluntary_ctxt_switches"):
            vol = line.split()[1]
        elif line.startswith("nonvoluntary_ctxt_switches"):
            nonvol = line.split()[1]
    run = wait = 0
    by_kind = {"jit": 0, "gc": 0, "vm": 0}
    try:
        for tid in os.listdir("/proc/%s/task" % pid):
            s = read("/proc/%s/task/%s/schedstat" % (pid, tid)).split()
            if len(s) >= 2:
                run += int(s[0])
                wait += int(s[1])
                kind = thread_kind(pid, tid)
                if kind in by_kind:
                    by_kind[kind] += int(s[0])
    except OSError:
        pass
    return "%d,%s,%s,%s,%d,%d,%d,%d,%d" % (
        ticks, threads, vol, nonvol, run, wait, by_kind["jit"], by_kind["gc"], by_kind["vm"])


thread_kinds = {}


def thread_kind(pid, tid):
    key = (pid, tid)
    kind = thread_kinds.get(key)
    if kind is None:
        comm = read("/proc/%s/task/%s/comm" % (pid, tid)).strip()
        if not comm:
            return "app"
        if "Compiler" in comm:
            kind = "jit"
        elif comm.startswith("GC Thread") or comm.startswith("G1 "):
            kind = "gc"
        elif comm == "VM Thread":
            kind = "vm"
        else:
            kind = "app"
        thread_kinds[key] = kind
    return kind


period = 0.010
next_tick = time.monotonic()
tick = 0
late = 0
java = {}
self_pid = str(os.getpid())
while running:
    now_ms = "%.1f" % (time.time() * 1000)
    r, b, c, jiffies = proc_stat()
    some, full = psi("/proc/pressure/cpu")
    out.write("S,%s,%s,%s,%s,%s,%s,%s\n" % (now_ms, r, b, c, some, full, ",".join(schedstat())))
    if tick % 10 == 0:
        out.write("J,%s,%s\n" % (now_ms, ",".join(jiffies)))
        rd, wr, io, rx, tx = disk_net()
        out.write("M,%s,%s,%s,%s,%d,%d,%d,%d,%d\n" % (
            now_ms, mem_avail(), psi("/proc/pressure/memory")[0], psi("/proc/pressure/io")[0],
            rd, wr, io, rx, tx))
    if tick % 25 == 0:
        java = find_java()
    if tick % 100 == 0:
        stat = read("/proc/%s/stat" % self_pid)
        f = stat[stat.rfind(")") + 2:].split()
        out.write("X,%s,%d,%d\n" % (now_ms, (int(f[11]) + int(f[12])) * 10, late))
        out.flush()
    if tick % 25 == 0:
        for pid, kind in list(java.items()):
            s = proc_sample(pid)
            if s is None:
                java.pop(pid, None)
            else:
                out.write("P,%s,%s,%s,%s\n" % (now_ms, pid, kind, s))
    tick += 1
    next_tick += period
    delay = next_tick - time.monotonic()
    if delay > 0:
        time.sleep(delay)
    else:
        late += 1
        if delay < -1:
            next_tick = time.monotonic()
out.flush()
out.close()
