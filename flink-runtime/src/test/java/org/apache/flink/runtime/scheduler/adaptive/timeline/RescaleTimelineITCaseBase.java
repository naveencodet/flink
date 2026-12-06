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
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.testtasks.OnceBlockingNoOpInvokable;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResource;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.util.RestartStrategyUtils;

import org.junit.jupiter.api.AfterEach;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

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

    protected static final Duration EXECUTING_COOLDOWN = Duration.ofMillis(100);

    private static final int MAX_COOLDOWN_RACE_ATTEMPTS = 3;

    private static final Logger LOG = LoggerFactory.getLogger(RescaleTimelineITCaseBase.class);

    // DO NOT MERGE: FLINK-40789 cooldown diagnostics. DIAG_COOLDOWN=race sends the requirements
    // update right after RUNNING and runs each scenario once, as on master; any other value waits
    // out the cooldown and retries, as in the fix. DIAG_COOLDOWN_DELAY_MS sleeps between the
    // update and the test's next action. DIAG_COOLDOWN_FORCE_RETRY=1 makes the first attempt of
    // each scenario skip the wait and sleep 150 ms after the update, to exercise the retry.
    private static final boolean DIAG_COOLDOWN_RACE = "race".equals(System.getenv("DIAG_COOLDOWN"));
    private static final long DIAG_COOLDOWN_DELAY_MS = diagLong("DIAG_COOLDOWN_DELAY_MS");
    private static final boolean DIAG_COOLDOWN_FORCE_RETRY =
            "1".equals(System.getenv("DIAG_COOLDOWN_FORCE_RETRY"));
    private int diagAttempt;

    private static long diagLong(String name) {
        final String value = System.getenv(name);
        return value == null || value.isEmpty() ? 0L : Long.parseLong(value);
    }

    private boolean diagSkipCooldownWait() {
        return DIAG_COOLDOWN_RACE || (DIAG_COOLDOWN_FORCE_RETRY && diagAttempt == 1);
    }

    protected void diagMark(String event, JobGraph jobGraph) {
        LOG.info("RESDIAG cd {} job={} attempt={}", event, jobGraph.getJobID(), diagAttempt);
    }

    private static String diagHistory(ExecutionGraphInfo executionGraphInfo) {
        return rescaleHistoryOf(executionGraphInfo).stream()
                .map(
                        r ->
                                r.getTriggerCause()
                                        + "/"
                                        + r.getTerminatedReason()
                                        + "/"
                                        + r.getStartTimestamp()
                                        + "/"
                                        + r.getEndTimestamp())
                .collect(Collectors.joining(";"));
    }

    protected MiniClusterResource miniClusterResource;

    /** A test scenario that is run on the current cluster, see {@link #runRetryingCooldownRace}. */
    @FunctionalInterface
    protected interface Scenario {
        ExecutionGraphInfo run(MiniCluster miniCluster) throws Exception;
    }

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
                EXECUTING_COOLDOWN);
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
                                .build());
        miniClusterResource.before();
        // A young GC stops every thread of this JVM, including both TaskManagers, and on a busy
        // CI machine it can last most of the 50ms submission stabilization timeout. The second
        // TaskManager then offers its slots too late, the job starts with fewer slots and an
        // extra rescale breaks the expected history. Collecting garbage here, before the test
        // submits its job, keeps young GCs out of that window.
        System.gc();
        LOG.info(
                "RESDIAG cluster started cooldown={} delayMs={} forceRetry={}",
                DIAG_COOLDOWN_RACE ? "race" : "wait",
                DIAG_COOLDOWN_DELAY_MS,
                DIAG_COOLDOWN_FORCE_RETRY);
    }

    @AfterEach
    void tearDown() {
        if (miniClusterResource != null) {
            miniClusterResource.after();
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
        final AtomicInteger parallelismPolls = new AtomicInteger();
        final AtomicInteger runningPolls = new AtomicInteger();
        CommonTestUtils.waitUntilCondition(
                () -> {
                    parallelismPolls.incrementAndGet();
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
                    return executionJobVertex.getParallelism() == targetParallelism;
                });
        CommonTestUtils.waitUntilCondition(
                () -> {
                    runningPolls.incrementAndGet();
                    return miniClusterResource
                                    .getMiniCluster()
                                    .getJobStatus(jobGraph.getJobID())
                                    .get()
                            == JobStatus.RUNNING;
                });
        LOG.info(
                "RESDIAG cd running-seen job={} target={} parallelismPolls={} runningPolls={} attempt={}",
                jobGraph.getJobID(),
                targetParallelism,
                parallelismPolls.get(),
                runningPolls.get(),
                diagAttempt);
    }

    protected void updateJobResourceRequirements(
            MiniCluster miniCluster, JobGraph jobGraph, int lowerBound, int upperBound)
            throws ExecutionException, InterruptedException {
        LOG.info(
                "RESDIAG cd update-send job={} bounds={}-{} attempt={}",
                jobGraph.getJobID(),
                lowerBound,
                upperBound,
                diagAttempt);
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
        LOG.info("RESDIAG cd update-ack job={} attempt={}", jobGraph.getJobID(), diagAttempt);
        final long delayMs =
                diagAttempt == 0
                        ? 0L
                        : DIAG_COOLDOWN_FORCE_RETRY && diagAttempt == 1
                                ? 150L
                                : DIAG_COOLDOWN_DELAY_MS;
        if (delayMs > 0) {
            LOG.info(
                    "RESDIAG cd delay job={} ms={} attempt={}",
                    jobGraph.getJobID(),
                    delayMs,
                    diagAttempt);
            Thread.sleep(delayMs);
        }
    }

    /**
     * Waits until the executing cooldown that started when the job last reached RUNNING has passed,
     * plus the same time again as margin for the JobMaster's cooldown timer.
     *
     * <p>A requirements update that cannot change the parallelism opens a rescale that the
     * scheduler closes as {@link TerminatedReason#NO_RESOURCES_OR_PARALLELISMS_CHANGE} when the
     * cooldown ends. Sent during the cooldown, the update therefore races with the test's next
     * action; sent after it, the rescale stays open until the job's next transition.
     */
    protected void waitForCooldownToPass(JobGraph jobGraph) throws Exception {
        if (diagSkipCooldownWait()) {
            diagMark("cooldown-wait-skipped", jobGraph);
            return;
        }
        final long waitStart = System.currentTimeMillis();
        final long runningSince =
                miniClusterResource
                        .getMiniCluster()
                        .getArchivedExecutionGraph(jobGraph.getJobID())
                        .get()
                        .getStatusTimestamp(JobStatus.RUNNING);
        final long cooldownPassed = runningSince + 2 * EXECUTING_COOLDOWN.toMillis();
        CommonTestUtils.waitUntilCondition(() -> System.currentTimeMillis() >= cooldownPassed, 10L);
        LOG.info(
                "RESDIAG cd cooldown-wait job={} runningSince={} waitedMs={} attempt={}",
                jobGraph.getJobID(),
                runningSince,
                System.currentTimeMillis() - waitStart,
                diagAttempt);
    }

    /**
     * Runs a scenario whose requirements update must still be an open rescale when the test acts
     * next. If the rescale history shows that the cooldown closed that rescale anyway, which {@link
     * #waitForCooldownToPass} only leaves possible when the JobMaster's cooldown timer fires late,
     * the scenario is re-run on a fresh cluster. Any other outcome is returned for the test to
     * assert, including that of the last attempt.
     */
    protected ExecutionGraphInfo runRetryingCooldownRace(
            Configuration configuration, Scenario scenario) throws Exception {
        try {
            return diagRunRetryingCooldownRace(configuration, scenario);
        } finally {
            diagAttempt = 0;
        }
    }

    private ExecutionGraphInfo diagRunRetryingCooldownRace(
            Configuration configuration, Scenario scenario) throws Exception {
        for (int attempt = 1; ; attempt++) {
            diagAttempt = attempt;
            final ExecutionGraphInfo executionGraphInfo =
                    scenario.run(miniClusterResource.getMiniCluster());
            final Optional<Rescale> closedByCooldown =
                    rescaleHistoryOf(executionGraphInfo).stream()
                            .filter(RescaleTimelineITCaseBase::isUpdateRescaleClosedByCooldown)
                            .findFirst();
            LOG.info(
                    "RESDIAG cd scenario-done job={} attempt={} mode={} closedByCooldown={} history={}",
                    executionGraphInfo.getArchivedExecutionGraph().getJobID(),
                    attempt,
                    DIAG_COOLDOWN_RACE ? "race" : "wait",
                    closedByCooldown.isPresent(),
                    diagHistory(executionGraphInfo));
            if (DIAG_COOLDOWN_RACE
                    || !closedByCooldown.isPresent()
                    || attempt == MAX_COOLDOWN_RACE_ATTEMPTS) {
                return executionGraphInfo;
            }
            LOG.warn(
                    "Attempt {} of {}: the executing cooldown closed the requirements update"
                            + " rescale before the test's next action reached the JobMaster,"
                            + " re-running the scenario on a fresh cluster: {}",
                    attempt,
                    MAX_COOLDOWN_RACE_ATTEMPTS,
                    closedByCooldown.get());
            miniClusterResource.after();
            OnceBlockingNoOpInvokable.reset();
            startCluster(configuration);
        }
    }

    private static boolean isUpdateRescaleClosedByCooldown(Rescale rescale) {
        return rescale.getTriggerCause() == TriggerCause.UPDATE_REQUIREMENT
                && rescale.getTerminatedReason()
                        == TerminatedReason.NO_RESOURCES_OR_PARALLELISMS_CHANGE;
    }

    protected static List<Rescale> rescaleHistoryOf(ExecutionGraphInfo executionGraphInfo) {
        final RescalesStatsSnapshot snapshot = executionGraphInfo.getRescalesStatsSnapshot();
        return snapshot == null ? Collections.emptyList() : snapshot.getRescaleHistory();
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
