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

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.time.Duration;

/**
 * Runs {@link MiniClusterWarmUp} once per test run, before the first test class that uses this
 * extension. The result is kept in the root extension context's store, so further test classes in
 * the same JVM reuse it instead of warming up again.
 */
class RescaleTimelineWarmUpExtension implements BeforeAllCallback {

    private static final ExtensionContext.Namespace NAMESPACE =
            ExtensionContext.Namespace.create(RescaleTimelineWarmUpExtension.class);

    @Override
    public void beforeAll(ExtensionContext context) {
        context.getRoot()
                .getStore(NAMESPACE)
                .getOrComputeIfAbsent("warm-up", key -> warmUp(), Duration.class);
    }

    // DO NOT MERGE: cold-start diagnostics. DIAG_WARMUP=on (default) | off | pause.
    private static final Duration DIAG_PAUSE = Duration.ofSeconds(2);

    private static Duration warmUp() {
        final String mode = System.getenv().getOrDefault("DIAG_WARMUP", "on");
        final org.slf4j.Logger log =
                org.slf4j.LoggerFactory.getLogger(RescaleTimelineWarmUpExtension.class);
        final long start = System.currentTimeMillis();
        log.info(
                "RESDIAG warm-up mode={} start forceRpcInvocationSerialization={}",
                mode,
                System.getProperties().containsKey("pekko.rpc.force-invocation-serialization"));
        try {
            final Duration took;
            if ("off".equals(mode)) {
                took = Duration.ZERO;
            } else if ("pause".equals(mode)) {
                Thread.sleep(DIAG_PAUSE.toMillis());
                took = DIAG_PAUSE;
            } else {
                took = MiniClusterWarmUp.run();
            }
            log.info(
                    "RESDIAG warm-up mode={} done in {} ms",
                    mode,
                    System.currentTimeMillis() - start);
            return took;
        } catch (Exception e) {
            throw new IllegalStateException("Warming up the JVM failed.", e);
        }
    }
}
