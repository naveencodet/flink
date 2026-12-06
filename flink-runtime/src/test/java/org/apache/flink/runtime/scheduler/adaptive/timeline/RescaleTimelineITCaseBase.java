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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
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

    // DO NOT MERGE: FLINK-40789 cooldown diagnostics for the final fix. DIAG_COLD=1 skips the
    // history-disabled variants, so a history-enabled variant is the first test in its JVM.
    protected static final boolean DIAG_COLD = "1".equals(System.getenv("DIAG_COLD"));

    private static final Logger LOG = LoggerFactory.getLogger(RescaleTimelineITCaseBase.class);

    private JobGraph diagJob;
    private boolean diagActed;

    protected void diagMark(String event, JobGraph jobGraph) {
        diagActed = true;
        LOG.info("RESDIAG cd {} job={} attempt=1", event, jobGraph.getJobID());
    }

    private void diagScenarioDone() {
        if (diagJob == null || !diagActed || miniClusterResource == null) {
            diagJob = null;
            diagActed = false;
            return;
        }
        try {
            final ExecutionGraphInfo info =
                    miniClusterResource
                            .getMiniCluster()
                            .getExecutionGraphInfo(diagJob.getJobID())
                            .get(10, TimeUnit.SECONDS);
            final List<Rescale> history =
                    info.getRescalesStatsSnapshot() == null
                            ? Collections.emptyList()
                            : info.getRescalesStatsSnapshot().getRescaleHistory();
            final boolean closed =
                    history.stream()
                            .anyMatch(
                                    r ->
                                            r.getTriggerCause() == TriggerCause.UPDATE_REQUIREMENT
                                                    && r.getTerminatedReason()
                                                            == TerminatedReason
                                                                    .NO_RESOURCES_OR_PARALLELISMS_CHANGE);
            LOG.info(
                    "RESDIAG cd scenario-done job={} attempt=1 mode=wait closedByCooldown={} history={}",
                    diagJob.getJobID(),
                    closed,
                    history.stream()
                            .map(
                                    r ->
                                            r.getTriggerCause()
                                                    + "/"
                                                    + r.getTerminatedReason()
                                                    + "/"
                                                    + r.getStartTimestamp()
                                                    + "/"
                                                    + r.getEndTimestamp())
                            .collect(Collectors.joining(";")));
        } catch (Exception e) {
            LOG.info("RESDIAG cd scenario-done-failed job={} attempt=1", diagJob.getJobID(), e);
        } finally {
            diagJob = null;
            diagActed = false;
        }
    }

    protected MiniClusterResource miniClusterResource;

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
        LOG.info("RESDIAG cluster started cooldown=wait cold={}", DIAG_COLD);
    }

    @AfterEach
    void tearDown() {
        diagScenarioDone();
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
                "RESDIAG cd running-seen job={} target={} parallelismPolls={} runningPolls={} attempt=1",
                jobGraph.getJobID(),
                targetParallelism,
                parallelismPolls.get(),
                runningPolls.get());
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
                "RESDIAG cd cooldown-wait job={} runningSince={} waitedMs={} attempt=1",
                jobGraph.getJobID(),
                runningSince,
                System.currentTimeMillis() - waitStart);
    }

    protected void updateJobResourceRequirements(
            MiniCluster miniCluster, JobGraph jobGraph, int lowerBound, int upperBound)
            throws ExecutionException, InterruptedException {
        diagJob = jobGraph;
        LOG.info(
                "RESDIAG cd update-send job={} bounds={}-{} attempt=1",
                jobGraph.getJobID(),
                lowerBound,
                upperBound);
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
        LOG.info("RESDIAG cd update-ack job={} attempt=1", jobGraph.getJobID());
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
