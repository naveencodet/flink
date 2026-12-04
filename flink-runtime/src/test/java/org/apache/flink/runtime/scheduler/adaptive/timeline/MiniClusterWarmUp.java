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
import org.apache.flink.runtime.execution.ExecutionState;
import org.apache.flink.runtime.executiongraph.AccessExecutionGraph;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.JobGraphTestUtils;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testtasks.BlockingNoOpInvokable;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.runtime.testutils.MiniClusterResource;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * Runs the MiniCluster path of the rescale timeline tests before they start: start a cluster,
 * run a job until all its subtasks are RUNNING, cancel it and close the cluster.
 *
 * <p>Each test class runs in a fresh JVM. Its first clusters run while classes load and the JIT
 * compiles Flink's code, which saturates the CPUs and can delay the second TaskManager's slot
 * offer past the submission stabilization window.
 */
final class MiniClusterWarmUp {

    static final int ROUNDS = 2;

    private static final int MAX_RUNNING_CHECKS = 600; // 60 s at the default 100 ms interval

    private static final Logger LOG = LoggerFactory.getLogger(MiniClusterWarmUp.class);

    private MiniClusterWarmUp() {}

    static Duration run() throws Exception {
        final long start = System.nanoTime();
        for (int round = 0; round < ROUNDS; round++) {
            runOnce();
        }
        final Duration took = Duration.ofNanos(System.nanoTime() - start);
        LOG.info("Warmed up the JVM with {} MiniCluster rounds in {} ms.", ROUNDS, took.toMillis());
        return took;
    }

    private static void runOnce() throws Exception {
        final MiniClusterResource cluster =
                new MiniClusterResource(
                        new MiniClusterResourceConfiguration.Builder()
                                .setConfiguration(RescaleTimelineITCaseBase.createConfiguration())
                                .setNumberSlotsPerTaskManager(
                                        RescaleTimelineITCaseBase.NUMBER_SLOTS_PER_TASK_MANAGER)
                                .setNumberTaskManagers(
                                        RescaleTimelineITCaseBase.NUMBER_TASK_MANAGERS)
                                .build());
        cluster.before();
        try {
            final JobVertex operator = new JobVertex("Warm-up operator");
            operator.setInvokableClass(BlockingNoOpInvokable.class);
            operator.setParallelism(RescaleTimelineITCaseBase.PARALLELISM);
            final JobGraph jobGraph = JobGraphTestUtils.streamingJobGraph(operator);
            final MiniCluster miniCluster = cluster.getMiniCluster();
            miniCluster.submitJob(jobGraph).get(60, TimeUnit.SECONDS);
            CommonTestUtils.waitUntilCondition(
                    () -> allSubtasksRunning(miniCluster, jobGraph), MAX_RUNNING_CHECKS);
            miniCluster.cancelJob(jobGraph.getJobID()).get(60, TimeUnit.SECONDS);
        } finally {
            cluster.after();
        }
    }

    private static boolean allSubtasksRunning(MiniCluster miniCluster, JobGraph jobGraph)
            throws Exception {
        final AccessExecutionGraph graph =
                miniCluster.getExecutionGraph(jobGraph.getJobID()).get(60, TimeUnit.SECONDS);
        return graph.getState() == JobStatus.RUNNING
                && graph.getAllVertices().values().stream()
                        .flatMap(vertex -> Arrays.stream(vertex.getTaskVertices()))
                        .allMatch(subtask -> subtask.getExecutionState() == ExecutionState.RUNNING);
    }
}
