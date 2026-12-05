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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RpcOptions;
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionJobVertex;
import org.apache.flink.runtime.executiongraph.ArchivedExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobResourceRequirements;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.resourcemanager.ResourceOverview;
import org.apache.flink.runtime.rest.messages.job.rescales.JobRescaleDetails.VertexParallelismRescaleInfo;
import org.apache.flink.runtime.scheduler.ExecutionGraphInfo;
import org.apache.flink.runtime.testtasks.OnceBlockingNoOpInvokable;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResource;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.util.RestartStrategyUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Shared fixture and helpers for the {@link RescaleTimeline} integration tests, reused by {@link
 * RescaleTimelineITCase} and {@link RescaleTimelineHistoryEnabledITCase}.
 */
@ExtendWith({RescaleTimelineWarmUpExtension.class, DiagJfrExtension.class})
abstract class RescaleTimelineITCaseBase {

    protected static final int NUMBER_SLOTS_PER_TASK_MANAGER = 2;
    protected static final int NUMBER_TASK_MANAGERS = 2;
    protected static final int PARALLELISM = NUMBER_SLOTS_PER_TASK_MANAGER * NUMBER_TASK_MANAGERS;
    protected static final JobVertexID JOB_VERTEX_ID = new JobVertexID();

    protected static final Duration EXECUTING_COOLDOWN = Duration.ofMillis(100);

    private static final int MAX_RACE_ATTEMPTS = 3;

    private static final Logger LOG = LoggerFactory.getLogger(RescaleTimelineITCaseBase.class);

    protected MiniClusterResource miniClusterResource;

    private final Set<JobID> jobsWithCheckedInitialSchedule = new HashSet<>();

    // DO NOT MERGE: FLINK-40789 diagnostics. DIAG_RESUBMIT=0 logs an early start instead of
    // resubmitting the job; DIAG_SAMPLER=1 runs the in-JVM sampler for each cluster.
    private static final boolean DIAG_RESUBMIT = !"0".equals(System.getenv("DIAG_RESUBMIT"));

    // DO NOT MERGE: FLINK-40789 diagnostics. DIAG_RPC_OVERRIDE=1 turns off the forced RPC
    // invocation serialization for the test clusters, whatever the system property says.
    private static final boolean DIAG_RPC_OVERRIDE = "1".equals(System.getenv("DIAG_RPC_OVERRIDE"));

    // DO NOT MERGE: FLINK-40789 diagnostics. DIAG_SLOT_WAIT=1 waits until all TaskManagers have
    // registered their slots at the ResourceManager before a test submits its job.
    private static final boolean DIAG_SLOT_WAIT = "1".equals(System.getenv("DIAG_SLOT_WAIT"));

    // DO NOT MERGE: FLINK-40789 diagnostics. DIAG_GC_BEFORE_SUBMIT=1 runs a GC as the last step
    // before a test submits its job, so the young generation starts the scheduling window empty.
    private static final boolean DIAG_GC_BEFORE_SUBMIT =
            "1".equals(System.getenv("DIAG_GC_BEFORE_SUBMIT"));

    private DiagSampler diagSampler;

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
        if (DIAG_RPC_OVERRIDE) {
            configuration.set(RpcOptions.FORCE_RPC_INVOCATION_SERIALIZATION, false);
        }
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
        LOG.info(
                "RESDIAG rpc invocation serialization effective={} override={}",
                RpcOptions.isForceRpcInvocationSerializationEnabled(configuration),
                DIAG_RPC_OVERRIDE);
        if (DIAG_SLOT_WAIT) {
            final MiniCluster cluster = miniClusterResource.getMiniCluster();
            final long waitStart = System.currentTimeMillis();
            CommonTestUtils.waitUntilCondition(
                    () ->
                            cluster.getResourceOverview().get().getNumberRegisteredSlots()
                                    == NUMBER_TASK_MANAGERS * NUMBER_SLOTS_PER_TASK_MANAGER);
            LOG.info("RESDIAG slot wait took {} ms", System.currentTimeMillis() - waitStart);
        }
        if (DIAG_GC_BEFORE_SUBMIT) {
            final long gcStart = System.currentTimeMillis();
            System.gc();
            LOG.info("RESDIAG gc before submit took {} ms", System.currentTimeMillis() - gcStart);
        }
        stopDiagSampler();
        diagSampler = DiagSampler.startIfEnabled(miniClusterResource.getMiniCluster());
    }

    private void stopDiagSampler() {
        if (diagSampler != null) {
            diagSampler.stop();
            diagSampler = null;
        }
    }

    @AfterEach
    void tearDown() {
        stopDiagSampler();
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

    /**
     * Waits until the job and all its subtasks are RUNNING with the target parallelism.
     *
     * <p>On the first wait for a job, it also checks that the initial schedule got all the slots.
     * The scheduler starts the job with the slots it has once the submission stabilization window
     * after the first TaskManager's offer has passed, so a second TaskManager that offers later
     * adds a {@link TriggerCause#NEW_RESOURCE_AVAILABLE} rescale the test does not expect. In that
     * case the job is resubmitted as a new job on the same cluster.
     */
    protected void waitForVertexParallelismReachedAndJobRunning(
            JobGraph jobGraph, JobVertexID jobVertexId, int targetParallelism) throws Exception {
        final boolean initialSchedule = jobsWithCheckedInitialSchedule.add(jobGraph.getJobID());
        for (int attempt = 1; ; attempt++) {
            waitUntilRunningWithParallelism(jobGraph, jobVertexId, targetParallelism);
            if (!initialSchedule) {
                return;
            }
            final Optional<Rescale> earlyInitialSchedule =
                    findEarlyInitialSchedule(jobGraph, jobVertexId, targetParallelism);
            if (earlyInitialSchedule.isPresent() && !DIAG_RESUBMIT) {
                LOG.warn("RESDIAG early start, resubmit off: {}", earlyInitialSchedule.get());
                return;
            }
            if (!earlyInitialSchedule.isPresent() || attempt == MAX_RACE_ATTEMPTS) {
                return;
            }
            LOG.warn(
                    "RETRY: attempt {} of {}: the initial schedule started before all slots were"
                            + " offered, resubmitting the job as a new job: {}",
                    attempt,
                    MAX_RACE_ATTEMPTS,
                    earlyInitialSchedule.get());
            resubmitAsNewJob(jobGraph);
            jobsWithCheckedInitialSchedule.add(jobGraph.getJobID());
        }
    }

    private void waitUntilRunningWithParallelism(
            JobGraph jobGraph, JobVertexID jobVertexId, int targetParallelism) throws Exception {
        CommonTestUtils.waitUntilCondition(
                () -> {
                    // All checks on one snapshot: until the scheduler has created the execution
                    // graph it reports the JobGraph's parallelism, not the one the job runs with.
                    final ArchivedExecutionGraph archivedExecutionGraph =
                            miniClusterResource
                                    .getMiniCluster()
                                    .getArchivedExecutionGraph(jobGraph.getJobID())
                                    .get();
                    assertThat(archivedExecutionGraph.getState().isGloballyTerminalState())
                            .as("job %s ended while waiting for it to run", jobGraph.getJobID())
                            .isFalse();
                    final AccessExecutionJobVertex executionJobVertex =
                            archivedExecutionGraph.getAllVertices().get(jobVertexId);
                    return archivedExecutionGraph.getState() == JobStatus.RUNNING
                            && executionJobVertex != null
                            && executionJobVertex.getParallelism() == targetParallelism
                            && Arrays.stream(executionJobVertex.getTaskVertices())
                                    .allMatch(
                                            subtask ->
                                                    subtask.getExecutionState()
                                                            == ExecutionState.RUNNING);
                });
    }

    private Optional<Rescale> findEarlyInitialSchedule(
            JobGraph jobGraph, JobVertexID jobVertexId, int targetParallelism) throws Exception {
        return rescaleHistoryOf(
                        miniClusterResource
                                .getMiniCluster()
                                .getExecutionGraphInfo(jobGraph.getJobID())
                                .get())
                .stream()
                .filter(rescale -> rescale.getTriggerCause() == TriggerCause.INITIAL_SCHEDULE)
                .filter(
                        rescale -> {
                            final VertexParallelismRescaleInfo vertex =
                                    rescale.getVertices().get(jobVertexId);
                            return vertex != null
                                    && vertex.getPostRescaleParallelism() != null
                                    && vertex.getPostRescaleParallelism() < targetParallelism;
                        })
                .findFirst();
    }

    private void resubmitAsNewJob(JobGraph jobGraph) throws Exception {
        final MiniCluster miniCluster = miniClusterResource.getMiniCluster();
        miniCluster.cancelJob(jobGraph.getJobID()).get();
        CommonTestUtils.waitUntilCondition(
                () -> miniCluster.getJobStatus(jobGraph.getJobID()).get() == JobStatus.CANCELED);
        CommonTestUtils.waitUntilCondition(
                () -> {
                    final ResourceOverview overview = miniCluster.getResourceOverview().get();
                    return overview.getNumberFreeSlots() == overview.getNumberRegisteredSlots();
                });
        OnceBlockingNoOpInvokable.reset();
        jobGraph.setJobID(new JobID());
        miniCluster.submitJob(jobGraph).get();
    }

    protected void updateJobResourceRequirements(
            MiniCluster miniCluster, JobGraph jobGraph, int lowerBound, int upperBound)
            throws ExecutionException, InterruptedException {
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
        final long runningSince =
                miniClusterResource
                        .getMiniCluster()
                        .getArchivedExecutionGraph(jobGraph.getJobID())
                        .get()
                        .getStatusTimestamp(JobStatus.RUNNING);
        final long cooldownPassed = runningSince + 2 * EXECUTING_COOLDOWN.toMillis();
        CommonTestUtils.waitUntilCondition(() -> System.currentTimeMillis() >= cooldownPassed, 10L);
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
        for (int attempt = 1; ; attempt++) {
            final ExecutionGraphInfo executionGraphInfo =
                    scenario.run(miniClusterResource.getMiniCluster());
            final Optional<Rescale> closedByCooldown =
                    rescaleHistoryOf(executionGraphInfo).stream()
                            .filter(RescaleTimelineITCaseBase::isUpdateRescaleClosedByCooldown)
                            .findFirst();
            if (!closedByCooldown.isPresent() || attempt == MAX_RACE_ATTEMPTS) {
                return executionGraphInfo;
            }
            LOG.warn(
                    "RETRY: attempt {} of {}: the executing cooldown closed the requirements update"
                            + " rescale before the test's next action reached the JobMaster,"
                            + " re-running the scenario on a fresh cluster: {}",
                    attempt,
                    MAX_RACE_ATTEMPTS,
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
