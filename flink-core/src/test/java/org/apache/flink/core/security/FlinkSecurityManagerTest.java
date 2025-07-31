/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.core.security;

import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.testutils.TestingUtils;
import org.apache.flink.testutils.executor.TestExecutorExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.ByteArrayOutputStream;
import java.security.Permission;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@code FlinkUserSecurityManager}. */
class FlinkSecurityManagerTest {

    @RegisterExtension
    static final TestExecutorExtension<ScheduledExecutorService> EXECUTOR_RESOURCE =
            TestingUtils.defaultExecutorExtension();

    private static final int testExitCode = 123;
    SecurityManager originalSecurityManager;

    @BeforeEach
    void setUp() {
        originalSecurityManager = System.getSecurityManager();
    }

    @AfterEach
    void tearDown() {
        System.setSecurityManager(originalSecurityManager);
    }

    // ===== Forked JVM main classes for Bazel-incompatible tests =====

    /** Forked process main for testThrowUserExit. */
    public static class ThrowUserExitMain {
        public static void main(String[] args) {
            FlinkSecurityManager flinkSecurityManager =
                    new FlinkSecurityManager(ClusterOptions.UserSystemExitMode.THROW, false);
            flinkSecurityManager.monitorUserSystemExit();
            flinkSecurityManager.checkExit(testExitCode);
        }
    }

    /** Forked process main for testToggleUserExit. */
    public static class ToggleUserExitMain {
        public static void main(String[] args) {
            FlinkSecurityManager flinkSecurityManager =
                    new FlinkSecurityManager(ClusterOptions.UserSystemExitMode.THROW, false);
            // Should NOT throw before monitoring.
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (UserSystemExitException e) {
                System.err.println("Unexpected exception before monitoring: " + e);
                System.exit(2);
            }

            flinkSecurityManager.monitorUserSystemExit();

            // Should throw now.
            try {
                flinkSecurityManager.checkExit(testExitCode);
                System.err.println("Expected exception after monitoring not thrown");
                System.exit(3);
            } catch (UserSystemExitException e) {
                // expected
            }

            flinkSecurityManager.unmonitorUserSystemExit();

            // Should NOT throw after unmonitor.
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (UserSystemExitException e) {
                System.err.println("Unexpected exception after unmonitoring: " + e);
                System.exit(4);
            }
        }
    }

    /** Forked process main for testPerThreadThrowUserExit. */
    public static class PerThreadThrowUserExitMain {
        public static void main(String[] args) throws Exception {
            final int testExitCode = 123;
            FlinkSecurityManager flinkSecurityManager =
                    new FlinkSecurityManager(ClusterOptions.UserSystemExitMode.THROW, false);
            ExecutorService executorService =
                    java.util.concurrent.Executors.newSingleThreadExecutor();
            // Async thread test before enabling monitoring ensures it does not throw
            CompletableFuture<Void> future =
                    CompletableFuture.runAsync(
                            () -> flinkSecurityManager.checkExit(testExitCode), executorService);
            try {
                future.get();
            } catch (Exception e) {
                System.err.println("Unexpected exception before monitoring: " + e);
                System.exit(2);
            }
            flinkSecurityManager.monitorUserSystemExit();
            boolean threw = false;
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (UserSystemExitException e) {
                threw = true;
            }
            if (!threw) {
                System.err.println("Expected exception after monitoring not thrown");
                System.exit(3);
            }
            // This threaded exit should be allowed as thread is not spawned while monitor is
            // enabled.
            future =
                    CompletableFuture.runAsync(
                            () -> flinkSecurityManager.checkExit(testExitCode), executorService);
            try {
                future.get();
            } catch (Exception e) {
                System.err.println("Unexpected exception after monitoring: " + e);
                System.exit(4);
            }
            executorService.shutdown();
        }
    }

    /** Forked process main for testInheritedThrowUserExit. */
    public static class InheritedThrowUserExitMain {
        public static void main(String[] args) throws Exception {
            final int testExitCode = 123;
            FlinkSecurityManager flinkSecurityManager =
                    new FlinkSecurityManager(ClusterOptions.UserSystemExitMode.THROW, false);
            flinkSecurityManager.monitorUserSystemExit();
            boolean threw = false;
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (UserSystemExitException e) {
                threw = true;
            }
            if (!threw) {
                System.err.println("Expected exception after monitoring not thrown");
                System.exit(2);
            }
            Thread thread =
                    new Thread(
                            () -> {
                                boolean threadThrew = false;
                                try {
                                    flinkSecurityManager.checkExit(testExitCode);
                                } catch (UserSystemExitException e) {
                                    threadThrew = true;
                                }
                                if (!threadThrew) {
                                    System.err.println(
                                            "Expected exception not thrown in child thread");
                                    System.exit(3);
                                }
                            });
            thread.start();
            thread.join();
        }
    }

    /** Forked process main for testLogUserExit. */
    public static class LogUserExitMain {
        public static void main(String[] args) {
            final int testExitCode = 123;
            FlinkSecurityManager flinkSecurityManager =
                    new FlinkSecurityManager(ClusterOptions.UserSystemExitMode.LOG, false);
            flinkSecurityManager.monitorUserSystemExit();
            flinkSecurityManager.checkExit(testExitCode);
        }
    }

    /** Forked process main for testThrowConfiguration. */
    public static class ThrowConfigurationMain {
        public static void main(String[] args) {
            final int testExitCode = 123;
            Configuration configuration = new Configuration();
            configuration.set(
                    ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT,
                    ClusterOptions.UserSystemExitMode.THROW);
            FlinkSecurityManager flinkSecurityManager =
                    FlinkSecurityManager.fromConfiguration(configuration);

            if (flinkSecurityManager == null) {
                System.err.println("Expected non-null FlinkSecurityManager");
                System.exit(2);
            }
            if (flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be off by default");
                System.exit(3);
            }
            flinkSecurityManager.monitorUserSystemExit();
            if (!flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be on after monitorUserSystemExit()");
                System.exit(4);
            }
            boolean threw = false;
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (UserSystemExitException e) {
                threw = true;
            }
            if (!threw) {
                System.err.println("Expected exception after monitoring not thrown");
                System.exit(5);
            }
            flinkSecurityManager.unmonitorUserSystemExit();
            if (flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be false after unmonitor");
                System.exit(6);
            }
            flinkSecurityManager =
                    new FlinkSecurityManager(ClusterOptions.UserSystemExitMode.DISABLED, false);
            flinkSecurityManager.monitorUserSystemExit();
            if (!flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be on after monitorUserSystemExit()");
                System.exit(7);
            }
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (UserSystemExitException e) {
                System.err.println("Unexpected exception in disabled mode: " + e);
                System.exit(8);
            }
        }
    }

    /** Forked process main for testLogConfiguration. */
    public static class LogConfigurationMain {
        public static void main(String[] args) {
            final int testExitCode = 123;
            Configuration configuration = new Configuration();
            configuration.set(
                    ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT,
                    ClusterOptions.UserSystemExitMode.LOG);
            FlinkSecurityManager flinkSecurityManager =
                    FlinkSecurityManager.fromConfiguration(configuration);
            if (flinkSecurityManager == null) {
                System.err.println("Expected non-null FlinkSecurityManager");
                System.exit(2);
            }
            if (flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be off by default");
                System.exit(3);
            }
            flinkSecurityManager.monitorUserSystemExit();
            if (!flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be on after monitorUserSystemExit()");
                System.exit(4);
            }
            try {
                flinkSecurityManager.checkExit(testExitCode);
            } catch (Throwable t) {
                System.err.println("Unexpected exception in LOG mode: " + t);
                System.exit(5);
            }
            flinkSecurityManager.unmonitorUserSystemExit();
            if (flinkSecurityManager.userSystemExitMonitored()) {
                System.err.println("Expected monitoring to be off after unmonitorUserSystemExit()");
                System.exit(6);
            }
        }
    }

    /** Forked process main for testMultiSecurityManagersWithSetFirstAndUnmonitored. */
    public static class MultiSecurityManagersWithSetFirstAndUnmonitoredMain {
        public static void main(String[] args) {
            final int testExitCode = 123;
            Configuration configuration = new Configuration();
            configuration.set(
                    ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT,
                    ClusterOptions.UserSystemExitMode.THROW);
            configuration.set(ClusterOptions.HALT_ON_FATAL_ERROR, false);

            FlinkSecurityManager.setFromConfiguration(configuration);

            TestExitSecurityManager newSecurityManager = new TestExitSecurityManager();
            System.setSecurityManager(newSecurityManager);

            try {
                newSecurityManager.checkExit(testExitCode);
            } catch (Throwable t) {
                System.err.println("Unexpected exception in setFirstAndUnmonitored: " + t);
                System.exit(2);
            }
            if (newSecurityManager.getExitStatus() != testExitCode) {
                System.err.println(
                        "Expected exitStatus to be "
                                + testExitCode
                                + ", got "
                                + newSecurityManager.getExitStatus());
                System.exit(3);
            }
        }
    }

    /** Forked process main for testMultiSecurityManagersWithSetLastAndUnmonitored. */
    public static class MultiSecurityManagersWithSetLastAndUnmonitoredMain {
        public static void main(String[] args) {
            final int testExitCode = 123;
            Configuration configuration = new Configuration();
            configuration.set(
                    ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT,
                    ClusterOptions.UserSystemExitMode.THROW);
            configuration.set(ClusterOptions.HALT_ON_FATAL_ERROR, false);

            TestExitSecurityManager oldSecurityManager = new TestExitSecurityManager();
            System.setSecurityManager(oldSecurityManager);

            FlinkSecurityManager.setFromConfiguration(configuration);

            try {
                System.getSecurityManager().checkExit(testExitCode);
            } catch (Throwable t) {
                System.err.println("Unexpected exception in setLastAndUnmonitored: " + t);
                System.exit(2);
            }
            if (oldSecurityManager.getExitStatus() != testExitCode) {
                System.err.println(
                        "Expected exitStatus to be "
                                + testExitCode
                                + ", got "
                                + oldSecurityManager.getExitStatus());
                System.exit(3);
            }
        }
    }

    private void runForkedTest(Class<?> mainClass) throws Exception {
        runForkedTest(mainClass, null);
    }

    // Helper for all forked tests
    private void runForkedTest(
            Class<?> mainClass, java.util.function.BiConsumer<Integer, String> assertion)
            throws Exception {
        ProcessBuilder pb =
                new ProcessBuilder(
                        System.getProperty("java.home") + "/bin/java",
                        "-cp",
                        System.getProperty("java.class.path"),
                        mainClass.getName());
        pb.redirectErrorStream(true);
        Process process = pb.start();
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (var in = process.getInputStream()) {
            in.transferTo(baos);
        }
        int exitCode = process.waitFor();
        String output = baos.toString();
        if (assertion != null) {
            assertion.accept(exitCode, output);
        } else {
            assertThat(exitCode)
                    .withFailMessage(
                            "Forked JVM for %s failed with exit code %d and output:\n%s",
                            mainClass.getSimpleName(), exitCode, output)
                    .isEqualTo(0);
        }
    }

    // ====== TESTS ======

    @Test
    void testThrowUserExit() throws Exception {
        runForkedTest(
                ThrowUserExitMain.class,
                (exitCode, output) -> {
                    assertThat(output.contains("UserSystemExitException")).isTrue();
                    assertThat(exitCode).isNotEqualTo(0);
                });
    }

    @Test
    void testToggleUserExit() throws Exception {
        runForkedTest(ToggleUserExitMain.class);
    }

    @Test
    void testPerThreadThrowUserExit() throws Exception {
        runForkedTest(PerThreadThrowUserExitMain.class);
    }

    @Test
    void testInheritedThrowUserExit() throws Exception {
        runForkedTest(InheritedThrowUserExitMain.class);
    }

    @Test
    void testLogUserExit() throws Exception {
        runForkedTest(LogUserExitMain.class);
    }

    @Test
    void testThrowConfiguration() throws Exception {
        runForkedTest(ThrowConfigurationMain.class);
    }

    @Test
    void testLogConfiguration() throws Exception {
        runForkedTest(LogConfigurationMain.class);
    }

    @Test
    void testMultiSecurityManagersWithSetFirstAndUnmonitored() throws Exception {
        runForkedTest(MultiSecurityManagersWithSetFirstAndUnmonitoredMain.class);
    }

    @Test
    void testMultiSecurityManagersWithSetLastAndUnmonitored() throws Exception {
        runForkedTest(MultiSecurityManagersWithSetLastAndUnmonitoredMain.class);
    }

    // ====== Tests that do not require forked JVM ======

    @Test
    void testDisabledConfiguration() {
        Configuration configuration = new Configuration();
        FlinkSecurityManager flinkSecurityManager =
                FlinkSecurityManager.fromConfiguration(configuration);
        assertThat(flinkSecurityManager).isNull();

        configuration.set(
                ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT,
                ClusterOptions.UserSystemExitMode.DISABLED);
        flinkSecurityManager = FlinkSecurityManager.fromConfiguration(configuration);
        assertThat(flinkSecurityManager).isNull();

        configuration.set(ClusterOptions.HALT_ON_FATAL_ERROR, false);
        flinkSecurityManager = FlinkSecurityManager.fromConfiguration(configuration);
        assertThat(flinkSecurityManager).isNull();
    }

    @Test
    void testHaltConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set(ClusterOptions.HALT_ON_FATAL_ERROR, true);
        FlinkSecurityManager flinkSecurityManager =
                FlinkSecurityManager.fromConfiguration(configuration);
        assertThat(flinkSecurityManager).isNotNull();
    }

    @Test
    void testInvalidConfiguration() {
        assertThatThrownBy(
                        () -> {
                            Configuration configuration = new Configuration();
                            configuration.set(ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT, null);
                            FlinkSecurityManager.fromConfiguration(configuration);
                        })
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testExistingSecurityManagerRespected() {
        SecurityManager originalSecurityManager =
                new SecurityManager() {
                    @Override
                    public void checkPermission(Permission perm) {
                        throw new SecurityException("not allowed");
                    }
                };
        FlinkSecurityManager flinkSecurityManager =
                new FlinkSecurityManager(
                        ClusterOptions.UserSystemExitMode.DISABLED, false, originalSecurityManager);

        assertThatThrownBy(() -> flinkSecurityManager.checkExit(testExitCode))
                .isInstanceOf(SecurityException.class)
                .hasMessage("not allowed");
    }

    @Test
    void testRegistrationNotAllowedByExistingSecurityManager() {
        Configuration configuration = new Configuration();
        configuration.set(
                ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT, ClusterOptions.UserSystemExitMode.THROW);

        System.setSecurityManager(
                new SecurityManager() {

                    private boolean fired;

                    @Override
                    public void checkPermission(Permission perm) {
                        if (!fired && perm.getName().equals("setSecurityManager")) {
                            try {
                                throw new SecurityException("not allowed");
                            } finally {
                                fired = true;
                            }
                        }
                    }
                });

        assertThatThrownBy(() -> FlinkSecurityManager.setFromConfiguration(configuration))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("Could not register security manager");
    }

    @Test
    void testMultiSecurityManagersWithSetFirstAndMonitored() {
        Configuration configuration = new Configuration();

        configuration.set(
                ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT, ClusterOptions.UserSystemExitMode.THROW);
        configuration.set(ClusterOptions.HALT_ON_FATAL_ERROR, false);

        FlinkSecurityManager.setFromConfiguration(configuration);

        TestExitSecurityManager newSecurityManager = new TestExitSecurityManager();
        System.setSecurityManager(newSecurityManager);

        FlinkSecurityManager.monitorUserSystemExitForCurrentThread();
        assertThatThrownBy(() -> newSecurityManager.checkExit(testExitCode))
                .isInstanceOf(UserSystemExitException.class);
        assertThat(newSecurityManager.getExitStatus()).isEqualTo(testExitCode);
    }

    @Test
    void testMultiSecurityManagersWithSetLastAndMonitored() {
        Configuration configuration = new Configuration();

        configuration.set(
                ClusterOptions.INTERCEPT_USER_SYSTEM_EXIT, ClusterOptions.UserSystemExitMode.THROW);
        configuration.set(ClusterOptions.HALT_ON_FATAL_ERROR, false);

        TestExitSecurityManager oldSecurityManager = new TestExitSecurityManager();
        System.setSecurityManager(oldSecurityManager);

        FlinkSecurityManager.setFromConfiguration(configuration);

        FlinkSecurityManager.monitorUserSystemExitForCurrentThread();
        assertThatThrownBy(() -> System.getSecurityManager().checkExit(testExitCode))
                .isInstanceOf(UserSystemExitException.class);
        assertThat(oldSecurityManager.getExitStatus()).isNull();
    }

    // ====== TestExitSecurityManager helper ======
    private static class TestExitSecurityManager extends SecurityManager {
        private final SecurityManager originalSecurityManager;
        private Integer exitStatus;

        public TestExitSecurityManager() {
            originalSecurityManager = System.getSecurityManager();
        }

        @Override
        public void checkExit(int status) {
            exitStatus = status;
            if (originalSecurityManager != null) {
                originalSecurityManager.checkExit(status);
            }
        }

        @Override
        public void checkPermission(Permission perm) {}

        public Integer getExitStatus() {
            return exitStatus;
        }
    }
}
