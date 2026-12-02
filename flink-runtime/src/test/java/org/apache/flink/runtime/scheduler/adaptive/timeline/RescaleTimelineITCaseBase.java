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

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.RpcServiceSharing;
import org.apache.flink.runtime.rest.messages.job.rescales.SchedulerStateSpan;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.testtasks.OnceBlockingNoOpInvokable;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResource;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.util.RestartStrategyUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared fixture and helpers for the {@link RescaleTimeline} integration tests, reused by {@link
 * RescaleTimelineITCase} and {@link RescaleTimelineHistoryEnabledITCase}.
 */
abstract class RescaleTimelineITCaseBase {

    protected static final int NUMBER_SLOTS_PER_TASK_MANAGER = 2;
    protected static final int NUMBER_TASK_MANAGERS = 2;
    protected static final int PARALLELISM = NUMBER_SLOTS_PER_TASK_MANAGER * NUMBER_TASK_MANAGERS;
    protected static final JobVertexID JOB_VERTEX_ID = new JobVertexID();

    protected MiniClusterResource miniClusterResource;

    // ---- DIAG (local only, do not commit) ----
    private static final String RESDIAG_FILE = System.getenv("RESDIAG_FILE");
    private static final org.slf4j.Logger DIAG_LOG =
            org.slf4j.LoggerFactory.getLogger(RescaleTimelineITCaseBase.class);
    private static final long JVM_START = ManagementFactory.getRuntimeMXBean().getStartTime();
    private String diagTest = "?";
    private volatile long diagClusterStarted;
    private volatile long diagSlotsRegisteredMs = -1;
    private volatile int diagFirstRunningParallelism = -1;
    // DIAG_CPU=0 runs without the CPU sampler and slot poller, so nothing delays the test thread
    private static final boolean DIAG_CPU = !"0".equals(System.getenv("DIAG_CPU"));
    private final List<String> diagEvents = new ArrayList<>();
    private volatile JobGraph diagJob;

    protected void diagEvent(String name) {
        final long now = System.currentTimeMillis();
        synchronized (diagEvents) {
            diagEvents.add(name + "@" + now);
        }
    }

    private String diagTimeline(MiniCluster cluster) {
        final StringBuilder sb =
                new StringBuilder("timeline test=")
                        .append(diagTest)
                        .append(" mode=")
                        .append(DIAG_CPU ? "cpu" : "light")
                        .append(" events=[");
        synchronized (diagEvents) {
            sb.append(String.join(";", diagEvents));
        }
        sb.append("] rescales=[");
        final JobGraph job = diagJob;
        if (job == null || cluster == null) {
            return sb.append(']').toString();
        }
        try {
            final ExecutionGraphInfo info =
                    cluster.getExecutionGraphInfo(job.getJobID()).get(5, TimeUnit.SECONDS);
            if (info.getRescalesStatsSnapshot() != null) {
                final List<Rescale> history =
                        new ArrayList<>(info.getRescalesStatsSnapshot().getRescaleHistory());
                Collections.reverse(history);
                for (Rescale r : history) {
                    sb.append(r.getTriggerCause())
                            .append('/')
                            .append(r.getTerminatedReason())
                            .append('/')
                            .append(r.getStartTimestamp())
                            .append('/')
                            .append(r.getEndTimestamp())
                            .append('/');
                    if (r.getSchedulerStates() != null) {
                        for (SchedulerStateSpan s : r.getSchedulerStates()) {
                            sb.append(s.getState()).append('@').append(s.getEnterTimestamp());
                            sb.append('>');
                        }
                    }
                    sb.append(';');
                }
            }
            sb.append("] jobStatus=").append(info.getArchivedExecutionGraph().getState());
        } catch (Exception e) {
            sb.append("] historyError=").append(e.getClass().getSimpleName());
        }
        return sb.toString();
    }

    static void resdiag(String msg) {
        final String line =
                "RESDIAG t=" + (System.currentTimeMillis() - JVM_START) + " " + msg;
        System.out.println(line);
        DIAG_LOG.info(line);
        if (RESDIAG_FILE != null) {
            try {
                Files.write(
                        Paths.get(RESDIAG_FILE),
                        (line + "\n").getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (Exception ignored) {
            }
        }
    }

    private static String jvmState() {
        long gcCount = 0;
        long gcMs = 0;
        for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            gcCount += Math.max(0, gc.getCollectionCount());
            gcMs += Math.max(0, gc.getCollectionTime());
        }
        final Runtime rt = Runtime.getRuntime();
        final Map<String, Integer> groups = new TreeMap<>();
        int total = 0;
        int taskThreads = 0;
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (!t.isAlive()) {
                continue;
            }
            total++;
            final String n = t.getName();
            if (n.contains("Blocking operator")) {
                taskThreads++;
            }
            final String g = n.replaceAll("[0-9a-f]{8,}", "*").replaceAll("\\d+", "#");
            groups.merge(g, 1, Integer::sum);
        }
        final StringBuilder top = new StringBuilder();
        groups.entrySet().stream()
                .sorted((a, b) -> b.getValue() - a.getValue())
                .limit(6)
                .forEach(e -> top.append(e.getKey()).append('=').append(e.getValue()).append(';'));
        return "threads="
                + total
                + " taskThreads="
                + taskThreads
                + " heapUsedMB="
                + ((rt.totalMemory() - rt.freeMemory()) >> 20)
                + " gcCount="
                + gcCount
                + " gcMs="
                + gcMs
                + " load="
                + ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage()
                + " top=["
                + top
                + "]";
    }

    @BeforeEach
    void resdiagBefore(TestInfo testInfo) {
        diagTest =
                getClass().getSimpleName()
                        + "#"
                        + testInfo.getTestMethod().map(m -> m.getName()).orElse("?")
                        + testInfo.getDisplayName().replaceAll("\\s+", "");
        diagSlotsRegisteredMs = -1;
        diagFirstRunningParallelism = -1;
        synchronized (diagEvents) {
            diagEvents.clear();
        }
        diagJob = null;
        resdiag(
                "start test="
                        + diagTest
                        + " mode="
                        + (DIAG_CPU ? "cpu" : "light")
                        + " "
                        + jvmState());
    }

    /** DIAG: samples /proc/stat, cgroup cpu.stat and this JVM's CPU time every 25 ms. */
    static final class CpuSampler {
        private static final long PERIOD_MS = 25;
        private final List<long[]> procStats = new ArrayList<>();
        private final List<long[]> cgroup = new ArrayList<>();
        private final List<Long> jvmCpuNanos = new ArrayList<>();
        private final List<Long> wallMillis = new ArrayList<>();
        private final List<Long> gcMillis = new ArrayList<>();
        private volatile boolean running = true;
        private final Thread thread;
        // critical window: mark() right after job submission until reportAndStop() at RUNNING
        private int markIndex = -1;
        private long markPsiUs = -1;
        private long markCgroupPsiUs = -1;
        private Map<String, long[]> markThreads = new HashMap<>();
        private Map<String, long[]> markProcs = new HashMap<>();

        CpuSampler() {
            sample();
            thread =
                    new Thread(
                            () -> {
                                while (running) {
                                    try {
                                        Thread.sleep(PERIOD_MS);
                                    } catch (InterruptedException e) {
                                        return;
                                    }
                                    sample();
                                }
                            },
                            "diag-cpu-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        private synchronized void sample() {
            wallMillis.add(System.currentTimeMillis());
            jvmCpuNanos.add(
                    ((com.sun.management.OperatingSystemMXBean)
                                    ManagementFactory.getOperatingSystemMXBean())
                            .getProcessCpuTime());
            long gc = 0;
            for (GarbageCollectorMXBean b : ManagementFactory.getGarbageCollectorMXBeans()) {
                gc += Math.max(0, b.getCollectionTime());
            }
            gcMillis.add(gc);
            procStats.add(readProcStat());
            cgroup.add(readCgroupCpuStat());
            if (wallMillis.size() > 2000) {
                running = false;
            }
        }

        // per line: [busy, idle, steal] in jiffies, line 0 = all cpus, then cpu0..cpuN
        private static long[] readProcStat() {
            try {
                final List<String> lines = Files.readAllLines(Paths.get("/proc/stat"));
                final List<Long> out = new ArrayList<>();
                for (String l : lines) {
                    if (!l.startsWith("cpu")) {
                        continue;
                    }
                    final String[] f = l.trim().split("\\s+");
                    final long user = Long.parseLong(f[1]);
                    final long nice = Long.parseLong(f[2]);
                    final long system = Long.parseLong(f[3]);
                    final long idle = Long.parseLong(f[4]);
                    final long iowait = f.length > 5 ? Long.parseLong(f[5]) : 0;
                    final long irq = f.length > 6 ? Long.parseLong(f[6]) : 0;
                    final long softirq = f.length > 7 ? Long.parseLong(f[7]) : 0;
                    final long steal = f.length > 8 ? Long.parseLong(f[8]) : 0;
                    out.add(user + nice + system + irq + softirq);
                    out.add(idle + iowait);
                    out.add(steal);
                }
                final long[] r = new long[out.size()];
                for (int i = 0; i < r.length; i++) {
                    r[i] = out.get(i);
                }
                return r;
            } catch (Exception e) {
                return new long[0];
            }
        }

        // [usage_usec, nr_throttled, throttled_usec], cgroup v2 only
        private static long[] readCgroupCpuStat() {
            try {
                long usage = -1;
                long nrThrottled = -1;
                long throttled = -1;
                for (String l : Files.readAllLines(Paths.get("/sys/fs/cgroup/cpu.stat"))) {
                    final String[] f = l.trim().split("\\s+");
                    if (f[0].equals("usage_usec")) {
                        usage = Long.parseLong(f[1]);
                    } else if (f[0].equals("nr_throttled")) {
                        nrThrottled = Long.parseLong(f[1]);
                    } else if (f[0].equals("throttled_usec")) {
                        throttled = Long.parseLong(f[1]);
                    }
                }
                return new long[] {usage, nrThrottled, throttled};
            } catch (Exception e) {
                return new long[] {-1, -1, -1};
            }
        }

        synchronized void mark() {
            if (markIndex >= 0 || !running) {
                return;
            }
            sample();
            markIndex = wallMillis.size() - 1;
            markPsiUs = readPsiSomeTotalUs("/proc/pressure/cpu");
            markCgroupPsiUs = readPsiSomeTotalUs("/sys/fs/cgroup/cpu.pressure");
            markThreads = readThreadSchedstat(null);
            markProcs = readProcTicks(null);
        }

        // PSI "some" total: microseconds in which at least one runnable task waited for a CPU
        private static long readPsiSomeTotalUs(String path) {
            try {
                for (String l : Files.readAllLines(Paths.get(path))) {
                    if (l.startsWith("some")) {
                        return Long.parseLong(l.substring(l.indexOf("total=") + 6).trim());
                    }
                }
            } catch (Exception ignored) {
            }
            return -1;
        }

        // tid -> [runNs, runqueueWaitNs] of this JVM's threads, from /proc/self/task/*/schedstat
        private static Map<String, long[]> readThreadSchedstat(Map<String, String> names) {
            final Map<String, long[]> out = new HashMap<>();
            try (DirectoryStream<Path> tasks =
                    Files.newDirectoryStream(Paths.get("/proc/self/task"))) {
                for (Path t : tasks) {
                    try {
                        final String[] f = readString(t.resolve("schedstat")).split("\\s+");
                        final String tid = t.getFileName().toString();
                        out.put(tid, new long[] {Long.parseLong(f[0]), Long.parseLong(f[1])});
                        if (names != null) {
                            names.put(tid, readString(t.resolve("comm")));
                        }
                    } catch (Exception ignored) {
                    }
                }
            } catch (Exception ignored) {
            }
            return out;
        }

        // pid -> [utime + stime clock ticks] of every process on the machine
        private static Map<String, long[]> readProcTicks(Map<String, String> names) {
            final Map<String, long[]> out = new HashMap<>();
            try (DirectoryStream<Path> procs =
                    Files.newDirectoryStream(
                            Paths.get("/proc"),
                            p -> p.getFileName().toString().chars().allMatch(Character::isDigit))) {
                for (Path p : procs) {
                    try {
                        final String s = readString(p.resolve("stat"));
                        final int close = s.lastIndexOf(')');
                        final String[] f = s.substring(close + 2).split("\\s+");
                        final String pid = p.getFileName().toString();
                        out.put(pid, new long[] {Long.parseLong(f[11]) + Long.parseLong(f[12])});
                        if (names != null) {
                            names.put(pid, s.substring(s.indexOf('(') + 1, close));
                        }
                    } catch (Exception ignored) {
                    }
                }
            } catch (Exception ignored) {
            }
            return out;
        }

        private static String readString(Path p) throws java.io.IOException {
            return new String(Files.readAllBytes(p), StandardCharsets.UTF_8).trim();
        }

        private static String processLabel(String pid, String comm) {
            if (pid.equals(String.valueOf(ProcessHandle.current().pid()))) {
                return "thisTestJvm";
            }
            String cmd = "";
            try {
                cmd = readString(Paths.get("/proc", pid, "cmdline")).replace('\0', ' ');
            } catch (Exception ignored) {
            }
            if (cmd.contains("surefire")) {
                return "otherTestJvm";
            }
            if (cmd.contains("plexus-classworlds") || cmd.contains("maven")) {
                return "maven";
            }
            return comm.replaceAll("\\s+", "_");
        }

        private String windowReport(int cores) {
            if (markIndex < 0) {
                return " win=none";
            }
            final int n = wallMillis.size();
            final long winMs = Math.max(1, wallMillis.get(n - 1) - wallMillis.get(markIndex));
            final StringBuilder sb = new StringBuilder(" winMs=").append(winMs);
            final long[] a = procStats.get(markIndex);
            final long[] b = procStats.get(n - 1);
            if (a.length >= 3 && a.length == b.length) {
                sb.append(" winAllCoresBusyPct=").append(pct(a, b, 0));
                sb.append(" winStealPct=").append(stealPct(a, b, 0));
                sb.append(" winPerCoreBusyPct=[");
                for (int c = 1; c <= cores; c++) {
                    sb.append(pct(a, b, c)).append(c < cores ? "," : "");
                }
                sb.append(']');
            }
            final double capacityNanos = winMs * 1_000_000.0 * cores;
            final long jvm = jvmCpuNanos.get(n - 1) - jvmCpuNanos.get(markIndex);
            sb.append(" winThisJvmPctOfAllCores=").append(Math.round(100.0 * jvm / capacityNanos));
            final long psi = readPsiSomeTotalUs("/proc/pressure/cpu");
            if (psi >= 0 && markPsiUs >= 0) {
                sb.append(" winCpuPressureSomePct=")
                        .append(Math.round(100.0 * (psi - markPsiUs) / (winMs * 1000.0)));
            }
            final long cgPsi = readPsiSomeTotalUs("/sys/fs/cgroup/cpu.pressure");
            if (cgPsi >= 0 && markCgroupPsiUs >= 0) {
                sb.append(" winCgroupCpuPressureSomePct=")
                        .append(Math.round(100.0 * (cgPsi - markCgroupPsiUs) / (winMs * 1000.0)));
            }

            final Map<String, String> threadNames = new HashMap<>();
            final Map<String, long[]> threads = readThreadSchedstat(threadNames);
            if (!threads.isEmpty()) {
                long run = 0;
                long wait = 0;
                final Map<String, long[]> groups = new HashMap<>();
                for (Map.Entry<String, long[]> e : threads.entrySet()) {
                    final long[] before = markThreads.getOrDefault(e.getKey(), new long[2]);
                    final long dr = e.getValue()[0] - before[0];
                    final long dw = e.getValue()[1] - before[1];
                    run += dr;
                    wait += dw;
                    final long[] g =
                            groups.computeIfAbsent(
                                    threadNames
                                            .getOrDefault(e.getKey(), "exited")
                                            .replaceAll("\\d+", "#"),
                                    k -> new long[2]);
                    g[0] += dr;
                    g[1] += dw;
                }
                sb.append(" winJvmThreadsRunMs=").append(run / 1_000_000);
                sb.append(" winJvmThreadsRunqWaitMs=").append(wait / 1_000_000);
                sb.append(" winTopWaitThreads(waitMs/runMs)=[");
                groups.entrySet().stream()
                        .sorted((x, y) -> Long.compare(y.getValue()[1], x.getValue()[1]))
                        .limit(5)
                        .forEach(
                                e ->
                                        sb.append(e.getKey().replaceAll("\\s+", "_"))
                                                .append('=')
                                                .append(e.getValue()[1] / 1_000_000)
                                                .append('/')
                                                .append(e.getValue()[0] / 1_000_000)
                                                .append(';'));
                sb.append(']');
            }

            final Map<String, String> procNames = new HashMap<>();
            final Map<String, long[]> procs = readProcTicks(procNames);
            if (!procs.isEmpty()) {
                final Map<String, Long> byLabel = new HashMap<>();
                procs.entrySet().stream()
                        .map(
                                e ->
                                        new Object[] {
                                            e.getKey(),
                                            e.getValue()[0]
                                                    - markProcs.getOrDefault(
                                                                    e.getKey(), new long[1])[0]
                                        })
                        .filter(x -> (Long) x[1] > 0)
                        .sorted((x, y) -> Long.compare((Long) y[1], (Long) x[1]))
                        .limit(8)
                        .forEach(
                                x ->
                                        byLabel.merge(
                                                processLabel(
                                                        (String) x[0],
                                                        procNames.getOrDefault((String) x[0], "?")),
                                                (Long) x[1],
                                                Long::sum));
                // 100 clock ticks per second on Linux, so one tick is 10 ms of CPU
                sb.append(" winTopProcsPctOfAllCores=[");
                byLabel.entrySet().stream()
                        .sorted((x, y) -> Long.compare(y.getValue(), x.getValue()))
                        .forEach(
                                e ->
                                        sb.append(e.getKey())
                                                .append('=')
                                                .append(
                                                        Math.round(
                                                                100.0 * e.getValue() * 10
                                                                        / (winMs * cores)))
                                                .append(';'));
                sb.append(']');
            }
            return sb.toString();
        }

        synchronized String reportAndStop() {
            sample();
            running = false;
            final int n = wallMillis.size();
            final long[] a = procStats.get(0);
            final long[] b = procStats.get(n - 1);
            final long wall = wallMillis.get(n - 1) - wallMillis.get(0);
            final StringBuilder sb = new StringBuilder();
            sb.append("intervalMs=").append(wall);
            sb.append(" availableProcessors=").append(Runtime.getRuntime().availableProcessors());
            if (a.length >= 3 && a.length == b.length) {
                final int cores = a.length / 3 - 1;
                sb.append(" procStatCores=").append(cores);
                sb.append(" allCoresBusyPct=").append(pct(a, b, 0));
                sb.append(" stealPct=").append(stealPct(a, b, 0));
                sb.append(" perCoreBusyPct=[");
                for (int c = 1; c <= cores; c++) {
                    sb.append(pct(a, b, c)).append(c < cores ? "," : "");
                }
                sb.append(']');
                final double capacityNanos = wall * 1_000_000.0 * cores;
                final long jvm = jvmCpuNanos.get(n - 1) - jvmCpuNanos.get(0);
                sb.append(" thisJvmPctOfAllCores=")
                        .append(Math.round(100.0 * jvm / Math.max(1, capacityNanos)));
            }
            final long[] ca = cgroup.get(0);
            final long[] cb = cgroup.get(n - 1);
            if (ca[0] >= 0 && cb[0] >= 0) {
                sb.append(" cgroupCpuMs=").append((cb[0] - ca[0]) / 1000);
                sb.append(" cgroupThrottledMs=").append((cb[2] - ca[2]) / 1000);
                sb.append(" cgroupThrottledPeriods=").append(cb[1] - ca[1]);
            }
            sb.append(" gcMs=").append(gcMillis.get(n - 1) - gcMillis.get(0));
            sb.append(
                    windowReport(
                            a.length >= 3 ? a.length / 3 - 1 : Runtime.getRuntime().availableProcessors()));
            sb.append(" timelineBusyPct/jvmPct=[");
            for (int i = 1; i < n; i++) {
                final long[] x = procStats.get(i - 1);
                final long[] y = procStats.get(i);
                if (x.length < 3 || x.length != y.length) {
                    continue;
                }
                final int cores = x.length / 3 - 1;
                final long dw = Math.max(1, wallMillis.get(i) - wallMillis.get(i - 1));
                final long dj = jvmCpuNanos.get(i) - jvmCpuNanos.get(i - 1);
                sb.append(pct(x, y, 0))
                        .append('/')
                        .append(Math.round(100.0 * dj / (dw * 1_000_000.0 * cores)))
                        .append(i < n - 1 ? " " : "");
            }
            sb.append(']');
            return sb.toString();
        }

        private static long pct(long[] a, long[] b, int line) {
            final long busy = b[3 * line] - a[3 * line];
            final long idle = b[3 * line + 1] - a[3 * line + 1];
            final long steal = b[3 * line + 2] - a[3 * line + 2];
            final long total = busy + idle + steal;
            return total <= 0 ? -1 : Math.round(100.0 * busy / total);
        }

        private static long stealPct(long[] a, long[] b, int line) {
            final long busy = b[3 * line] - a[3 * line];
            final long idle = b[3 * line + 1] - a[3 * line + 1];
            final long steal = b[3 * line + 2] - a[3 * line + 2];
            final long total = busy + idle + steal;
            return total <= 0 ? -1 : Math.round(100.0 * steal / total);
        }
    }

    private volatile CpuSampler diagCpuSampler;
    // ---- end DIAG ----

    protected static Configuration createConfiguration() {
        final Configuration configuration = new Configuration();
        configuration.set(JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.Adaptive);
        configuration.set(
                JobManagerOptions.SCHEDULER_SUBMISSION_RESOURCE_STABILIZATION_TIMEOUT,
                Duration.ofMillis(50));
        configuration.set(
                JobManagerOptions.SCHEDULER_EXECUTING_COOLDOWN_AFTER_RESCALING,
                // Use the 0.1 seconds to trigger the long-time non-terminal rescale event after a
                // rescaling.
                Duration.ofMillis(100));
        configuration.set(
                JobManagerOptions.SCHEDULER_EXECUTING_RESOURCE_STABILIZATION_TIMEOUT,
                Duration.ofMillis(50));
        configuration.set(
                JobManagerOptions.SCHEDULER_SUBMISSION_RESOURCE_WAIT_TIMEOUT,
                Duration.ofSeconds(2));
        return configuration;
    }

    /** Builds and starts the fixture cluster with the given configuration. */
    protected void startCluster(Configuration configuration) throws Exception {
        miniClusterResource =
                new MiniClusterResource(
                        new MiniClusterResourceConfiguration.Builder()
                                .setConfiguration(configuration)
                                .setNumberSlotsPerTaskManager(NUMBER_SLOTS_PER_TASK_MANAGER)
                                .setNumberTaskManagers(NUMBER_TASK_MANAGERS)
                                .setRpcServiceSharing(
                                        System.getenv("DIAG_RPC_DEDICATED") != null
                                                ? RpcServiceSharing.DEDICATED
                                                : RpcServiceSharing.SHARED)
                                .build());
        final long t0 = System.currentTimeMillis();
        miniClusterResource.before();
        diagClusterStarted = System.currentTimeMillis();
        final MiniCluster diagCluster = miniClusterResource.getMiniCluster();
        final Thread poller =
                new Thread(
                        () -> {
                            try {
                                while (diagCluster.isRunning()) {
                                    if (diagCluster.getResourceOverview().get().getNumberRegisteredSlots()
                                            == NUMBER_TASK_MANAGERS * NUMBER_SLOTS_PER_TASK_MANAGER) {
                                        diagSlotsRegisteredMs =
                                                System.currentTimeMillis() - diagClusterStarted;
                                        return;
                                    }
                                    Thread.sleep(5);
                                }
                            } catch (Exception ignored) {
                            }
                        });
        poller.setDaemon(true);
        if (DIAG_CPU) {
            poller.start();
            diagCpuSampler = new CpuSampler();
        }
        resdiag(
                "clusterStarted test="
                        + diagTest
                        + " beforeMs="
                        + (diagClusterStarted - t0)
                        + " rpcDedicated="
                        + (System.getenv("DIAG_RPC_DEDICATED") != null));
    }

    @AfterEach
    void tearDown() {
        if (miniClusterResource != null) {
            final MiniCluster diagCluster = miniClusterResource.getMiniCluster();
            resdiag(diagTimeline(diagCluster));
            final long t0 = System.currentTimeMillis();
            miniClusterResource.after();
            final long afterMs = System.currentTimeMillis() - t0;
            boolean terminated = false;
            try {
                terminated = diagCluster != null && diagCluster.closeAsync().isDone();
            } catch (Exception ignored) {
            }
            resdiag(
                    "end test="
                            + diagTest
                            + " afterMs="
                            + afterMs
                            + " terminated="
                            + terminated
                            + " slotsRegisteredMs="
                            + diagSlotsRegisteredMs
                            + " firstRunningParallelism="
                            + diagFirstRunningParallelism
                            + " "
                            + jvmState());
        }
    }

    protected JobGraph createBlockingJobGraph(int parallelism) {
        final JobVertex blockingOperator = new JobVertex("Blocking operator", JOB_VERTEX_ID);
        SlotSharingGroup sharingGroup = new SlotSharingGroup();
        sharingGroup.setSlotSharingGroupName("slot-sharing-group-A");
        blockingOperator.setSlotSharingGroup(sharingGroup);
        blockingOperator.setInvokableClass(OnceBlockingNoOpInvokable.class);
        blockingOperator.setParallelism(parallelism);
        final JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(blockingOperator);
        RestartStrategyUtils.configureFixedDelayRestartStrategy(jobGraph, 1, 0L);
        return jobGraph;
    }

    protected void waitForVertexParallelismReachedAndJobRunning(
            JobGraph jobGraph, JobVertexID jobVertexId, int targetParallelism) throws Exception {
        diagEvent("wait" + targetParallelism);
        if (diagJob == null) {
            diagJob = jobGraph;
        }
        final CpuSampler diagSampler = diagCpuSampler;
        if (diagSampler != null) {
            diagSampler.mark();
        }
        final int[] diagPolls = new int[2];
        CommonTestUtils.waitUntilCondition(
                () -> {
                    diagPolls[0]++;
                    final ArchivedExecutionGraph archivedExecutionGraph =
                            miniClusterResource
                                    .getMiniCluster()
                                    .getArchivedExecutionGraph(jobGraph.getJobID())
                                    .get();
                    final AccessExecutionJobVertex executionJobVertex =
                            archivedExecutionGraph.getAllVertices().get(jobVertexId);
                    if (executionJobVertex == null) {
                        // parallelism was not yet determined
                        return false;
                    }
                    final boolean reached =
                            executionJobVertex.getParallelism() == targetParallelism;
                    if (reached) {
                        diagEvent("parallelismOk(polls=" + diagPolls[0] + ")");
                    }
                    return reached;
                });
        CommonTestUtils.waitUntilCondition(
                () -> {
                    diagPolls[1]++;
                    final boolean running =
                            miniClusterResource.getMiniCluster().getJobStatus(jobGraph.getJobID()).get()
                                    == JobStatus.RUNNING;
                    if (running) {
                        diagEvent("running(polls=" + diagPolls[1] + ")");
                    }
                    if (DIAG_CPU && running && diagFirstRunningParallelism < 0) {
                        final AccessExecutionJobVertex v =
                                miniClusterResource
                                        .getMiniCluster()
                                        .getArchivedExecutionGraph(jobGraph.getJobID())
                                        .get()
                                        .getAllVertices()
                                        .get(jobVertexId);
                        diagFirstRunningParallelism = v == null ? -2 : v.getParallelism();
                        final CpuSampler sampler = diagCpuSampler;
                        if (sampler != null) {
                            diagCpuSampler = null;
                            resdiag(
                                    "cpu test="
                                            + diagTest
                                            + " firstParallelism="
                                            + diagFirstRunningParallelism
                                            + " "
                                            + sampler.reportAndStop());
                        }
                        resdiag(
                                "firstRunning test="
                                        + diagTest
                                        + " parallelism="
                                        + diagFirstRunningParallelism
                                        + " sinceClusterStartMs="
                                        + (System.currentTimeMillis() - diagClusterStarted)
                                        + " slotsRegisteredMs="
                                        + diagSlotsRegisteredMs);
                        diagEvent("runningReported");
                    }
                    return running;
                });
    }

    protected void updateJobResourceRequirements(
            MiniCluster miniCluster, JobGraph jobGraph, int lowerBound, int upperBound)
            throws ExecutionException, InterruptedException {
        diagEvent("update" + lowerBound + "-" + upperBound);
        miniCluster
                .updateJobResourceRequirements(
                        jobGraph.getJobID(),
                        JobResourceRequirements.newBuilder()
                                .setParallelismForJobVertex(
                                        jobGraph.getVertices().iterator().next().getID(),
                                        lowerBound,
                                        upperBound)
                                .build())
                .get();
        diagEvent("updateAck");
    }

    protected static void assertTerminalRelatedFields(
            Rescale rescale, TerminatedReason expectedTerminatedReason) {
        TerminatedReason terminatedReason = rescale.getTerminatedReason();
        assertThat(terminatedReason).isEqualTo(expectedTerminatedReason);
        assertThat(terminatedReason.getTerminalState())
                .isEqualTo(rescale.getTerminalState())
                .isEqualTo(expectedTerminatedReason.getTerminalState());
    }
}
