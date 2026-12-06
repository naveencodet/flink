#!/usr/bin/env python3
"""Reduces test-JVM unified logs to 10 ms buckets for FLINK-40789 diagnostics (fork only, do not
upstream). The logs come from
  -Xlog:gc*=info,safepoint=info,class+load=info,jit+compilation=debug:file=jvm-%p.log:timemillis,pid,tags

Writes CSV records with epoch-millisecond timestamps so they line up with the Flink logs:
  B,<pid>,<bucket_ms>,<jit_compiles>,<class_loads>,<gc_pause_ms>,<safepoint_ms>  non-empty buckets
  G,<pid>,<t_ms>,<gc pause summary line>                                      every GC pause
  F,<pid>,<first_t_ms>,<last_t_ms>,<jit_compiles>,<class_loads>,<gc_pauses>      per file
Usage: jvmlog_bucket.py <out.csv> <jvm-*.log>...
"""
import re
import sys
from collections import defaultdict

LINE = re.compile(r"^\[(\d+)ms\]\[(\d+)\]\[([^\]]*)\]\s?(.*)$")
PAUSE = re.compile(r"Pause .* (\d+(?:\.\d+)?)ms\s*$")
SAFEPOINT_TOTAL = re.compile(r"Total: (\d+) ns")

with open(sys.argv[1], "w") as out:
    for path in sys.argv[2:]:
        buckets = defaultdict(lambda: [0, 0, 0.0, 0.0])
        pid = ""
        first = last = None
        totals = [0, 0, 0]
        with open(path, errors="replace") as f:
            for line in f:
                m = LINE.match(line)
                if not m:
                    continue
                t = int(m.group(1))
                pid = m.group(2)
                tags = m.group(3).strip()
                msg = m.group(4).rstrip()
                first = t if first is None else min(first, t)
                last = t if last is None else max(last, t)
                b = buckets[t - t % 10]
                if tags == "jit,compilation":
                    b[0] += 1
                    totals[0] += 1
                elif tags == "class,load":
                    b[1] += 1
                    totals[1] += 1
                elif tags == "gc":
                    p = PAUSE.search(msg)
                    if p:
                        b[2] += float(p.group(1))
                        totals[2] += 1
                        out.write("G,%s,%d,%s\n" % (pid, t, msg.replace(",", ";")))
                elif tags == "safepoint":
                    s = SAFEPOINT_TOTAL.search(msg)
                    if s:
                        b[3] += int(s.group(1)) / 1e6
        for k in sorted(buckets):
            jit, cls, gc, sp = buckets[k]
            out.write("B,%s,%d,%d,%d,%.3f,%.3f\n" % (pid, k, jit, cls, gc, sp))
        if first is not None:
            out.write("F,%s,%d,%d,%d,%d,%d\n" % (pid, first, last, totals[0], totals[1], totals[2]))
