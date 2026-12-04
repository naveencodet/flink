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

import jdk.jfr.Recording;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;

/**
 * DO NOT MERGE: FLINK-40789 diagnostics. When DIAG_JFR_DIR is set, records a Java Flight Recording
 * of each rescale timeline ITCase class and writes it to {@code <DIAG_JFR_DIR>/<class>-<pid>.jfr}.
 * Only the events needed to explain stalls are on: CPU samples, parks, monitor waits, sleeps, slow
 * file I/O, safepoints, VM operations, GC pauses, long compilations and thread start/end.
 */
final class DiagJfrExtension implements BeforeAllCallback, AfterAllCallback {

    private static final String DIR = System.getenv("DIAG_JFR_DIR");
    private static final ExtensionContext.Namespace NAMESPACE =
            ExtensionContext.Namespace.create(DiagJfrExtension.class);

    @Override
    public void beforeAll(ExtensionContext context) {
        if (DIR == null || DIR.isEmpty()) {
            return;
        }
        final Recording recording = new Recording();
        recording.setName("FLINK-40789");
        recording.enable("jdk.ExecutionSample").withPeriod(Duration.ofMillis(20));
        recording.enable("jdk.NativeMethodSample").withPeriod(Duration.ofMillis(20));
        recording.enable("jdk.ThreadPark").withThreshold(Duration.ofMillis(5)).withStackTrace();
        recording
                .enable("jdk.JavaMonitorEnter")
                .withThreshold(Duration.ofMillis(2))
                .withStackTrace();
        recording
                .enable("jdk.JavaMonitorWait")
                .withThreshold(Duration.ofMillis(5))
                .withStackTrace();
        recording.enable("jdk.ThreadSleep").withThreshold(Duration.ofMillis(5)).withStackTrace();
        recording.enable("jdk.FileRead").withThreshold(Duration.ofMillis(5)).withStackTrace();
        recording.enable("jdk.FileWrite").withThreshold(Duration.ofMillis(5)).withStackTrace();
        recording.enable("jdk.SafepointBegin");
        recording.enable("jdk.SafepointStateSynchronization");
        recording.enable("jdk.SafepointEnd");
        recording.enable("jdk.ExecuteVMOperation").withThreshold(Duration.ofMillis(1));
        recording.enable("jdk.GarbageCollection");
        recording.enable("jdk.GCPhasePause");
        recording.enable("jdk.GCPhasePauseLevel1");
        recording.enable("jdk.Compilation").withThreshold(Duration.ofMillis(10));
        recording.enable("jdk.ThreadStart");
        recording.enable("jdk.ThreadEnd");
        recording.enable("jdk.CPULoad").withPeriod(Duration.ofMillis(100));
        recording.enable("jdk.ThreadCPULoad").withPeriod(Duration.ofSeconds(1));
        recording.setToDisk(true);
        recording.start();
        context.getStore(NAMESPACE).put("recording", recording);
    }

    @Override
    public void afterAll(ExtensionContext context) throws Exception {
        final Recording recording =
                context.getStore(NAMESPACE).remove("recording", Recording.class);
        if (recording == null) {
            return;
        }
        try {
            recording.stop();
            final Path dir = Paths.get(DIR);
            Files.createDirectories(dir);
            recording.dump(
                    dir.resolve(
                            context.getRequiredTestClass().getSimpleName()
                                    + "-"
                                    + ProcessHandle.current().pid()
                                    + ".jfr"));
        } finally {
            recording.close();
        }
    }
}
