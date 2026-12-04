/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.scheduler.adaptive.timeline;

import org.apache.flink.runtime.minicluster.MiniCluster;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.file.Files;
import java.nio.file.Paths;

/**
 * DO NOT MERGE: FLINK-40789 diagnostics. A port of the in-JVM sampler of the earlier diag runs,
 * enabled with DIAG_SAMPLER=1: from cluster start, one thread polls the ResourceManager's slot
 * count every 5 ms until all slots are registered, and one thread reads the process CPU time, the
 * GC counters, /proc/stat and the cgroup cpu.stat every 25 ms. All threads' CPU times are read
 * once at start and once at stop.
 */
final class DiagSampler {

    private static final boolean ENABLED = "1".equals(System.getenv("DIAG_SAMPLER"));
    private static final long CPU_PERIOD_MS = 25;
    private static final long POLL_PERIOD_MS = 5;
    private static final int SLOTS =
            RescaleTimelineITCaseBase.NUMBER_TASK_MANAGERS
                    * RescaleTimelineITCaseBase.NUMBER_SLOTS_PER_TASK_MANAGER;

    // Keeps the reads from being optimized away.
    private static volatile long sink;

    private volatile boolean running = true;
    private final Thread cpu;
    private final Thread poller;

    static DiagSampler startIfEnabled(MiniCluster cluster) {
        if (!ENABLED) {
            return null;
        }
        org.slf4j.LoggerFactory.getLogger(DiagSampler.class).info("RESDIAG sampler on");
        return new DiagSampler(cluster);
    }

    private DiagSampler(MiniCluster cluster) {
        threadSnapshot();
        poller =
                new Thread(
                        () -> {
                            try {
                                while (running && cluster.isRunning()) {
                                    if (cluster.getResourceOverview()
                                                    .get()
                                                    .getNumberRegisteredSlots()
                                            == SLOTS) {
                                        return;
                                    }
                                    Thread.sleep(POLL_PERIOD_MS);
                                }
                            } catch (Exception ignored) {
                                // diagnostics only
                            }
                        },
                        "diag-slot-poller");
        cpu =
                new Thread(
                        () -> {
                            while (running) {
                                sample();
                                try {
                                    Thread.sleep(CPU_PERIOD_MS);
                                } catch (InterruptedException e) {
                                    return;
                                }
                            }
                        },
                        "diag-cpu-sampler");
        poller.setDaemon(true);
        cpu.setDaemon(true);
        poller.start();
        cpu.start();
    }

    void stop() {
        running = false;
        cpu.interrupt();
        poller.interrupt();
        threadSnapshot();
    }

    private static void sample() {
        long v =
                ((com.sun.management.OperatingSystemMXBean)
                                ManagementFactory.getOperatingSystemMXBean())
                        .getProcessCpuTime();
        for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) {
            v += b.getCollectionTime();
        }
        v += parse("/proc/stat");
        v += parse("/sys/fs/cgroup/cpu.stat");
        sink += v;
    }

    private static void threadSnapshot() {
        final ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long v = 0;
        for (long id : threads.getAllThreadIds()) {
            v += Math.max(0, threads.getThreadCpuTime(id));
        }
        sink += v;
    }

    private static long parse(String path) {
        long v = 0;
        try {
            for (String line : Files.readAllLines(Paths.get(path))) {
                for (String field : line.trim().split("\\s+")) {
                    if (!field.isEmpty() && Character.isDigit(field.charAt(0))) {
                        v += Long.parseLong(field);
                    }
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // diagnostics only
        }
        return v;
    }
}
