/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.auron.flink.table.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.auron.flink.table.AuronFlinkTableTestBase;
import org.apache.auron.flink.table.runtime.UdfInvocationTraceFixture.Event;
import org.apache.auron.flink.table.runtime.UdfInvocationTraceFixture.Phase;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.api.Test;

/** Real SQL -> standalone native Calc -> Generate -> JNI -> generated UDF group. */
public class AuronUdfGroupITCase extends AuronFlinkTableTestBase {
    @Test
    public void testLocalGroupsRestoreInterleavedProjectionColumns() throws Exception {
        localArithmeticInput();
        tableEnvironment.createTemporarySystemFunction("local1", new LocalArithmetic(1, true));
        tableEnvironment.createTemporarySystemFunction("local2", new LocalArithmetic(2, true));
        assertThat(execute("SELECT a, local1(b) + 1, c, local2(b) + 1 FROM LOCAL_GROUP_INPUT"))
                .containsExactlyInAnyOrder(Row.of(10, 22, 3, 23), Row.of(10, null, 3, null));
    }

    @Test
    public void testRecursiveGroupsWithTwoNativeArithmeticBoundaries() throws Exception {
        localArithmeticInput();
        for (int i = 1; i <= 5; i++) {
            tableEnvironment.createTemporarySystemFunction("local" + i, new LocalArithmetic(i, true));
        }
        assertThat(execute(
                        "SELECT local5(local3(local1(a) + c, local2(b) + d), local4(e)) " + "FROM LOCAL_GROUP_INPUT"))
                .containsExactlyInAnyOrder(Row.of(57), Row.of((Object) null));
    }

    @Test
    public void testLocalGroupFollowedByNativeMultiplyAndScalarCallback() throws Exception {
        localArithmeticInput();
        for (int i = 1; i <= 4; i++) {
            tableEnvironment.createTemporarySystemFunction("local" + i, new LocalArithmetic(i, i != 4));
        }
        assertThat(execute("SELECT local4(local3(local1(a), local2(b)) * c) FROM LOCAL_GROUP_INPUT"))
                .containsExactlyInAnyOrder(Row.of(112), Row.of((Object) null));
    }

    private void localArithmeticInput() {
        environment.setParallelism(1);
        String data = TestValuesTableFactory.registerData(Arrays.asList(row(10, 20, 3, 4, 5), row(10, null, 3, 4, 5)));
        tableEnvironment.executeSql("CREATE TABLE LOCAL_GROUP_INPUT (a INT, b INT, c INT, d INT, e INT) WITH "
                + "('connector'='values','data-id'='" + data + "','failing-source'='false')");
    }

    public static class LocalArithmetic extends ScalarFunction {
        private final int id;
        private final boolean group;

        public LocalArithmetic(int id, boolean group) {
            this.id = id;
            this.group = group;
        }

        public Integer eval(Integer value) {
            assertCallback();
            return value == null ? null : value + id;
        }

        public Integer eval(Integer left, Integer right) {
            assertCallback();
            return left == null || right == null ? null : left + right + id;
        }

        private void assertCallback() {
            assertThat(Arrays.stream(Thread.currentThread().getStackTrace())
                            .anyMatch(frame -> frame.getClassName().endsWith(".MergedUDTFWrapperContext")))
                    .isEqualTo(group);
            if (!group) {
                assertThat(Arrays.stream(Thread.currentThread().getStackTrace())
                                .anyMatch(frame -> frame.getClassName().contains(".function.udf.")))
                        .isTrue();
            }
        }
    }

    @Test
    public void testStringFanInWithUnicodeAndNullsThroughNativeCallback() throws Exception {
        environment.setParallelism(1);
        String data = TestValuesTableFactory.registerData(
                Arrays.asList(row("a", "b"), row("中文", "😀"), row(null, "b"), row("a", null)));
        tableEnvironment.executeSql("CREATE TABLE GROUP_STRINGS (a STRING, b STRING) WITH "
                + "('connector'='values','data-id'='" + data + "','failing-source'='false')");
        tableEnvironment.createTemporarySystemFunction("string_suffix", new NativeStringFunction());
        tableEnvironment.createTemporarySystemFunction("string_fan_in", new NativeStringFunction());
        assertThat(execute("SELECT string_fan_in(string_suffix(a), string_suffix(b)) FROM GROUP_STRINGS"))
                .containsExactlyInAnyOrder(
                        Row.of("axbx"), Row.of("中文x😀x"), Row.of((Object) null), Row.of((Object) null));
    }

    @Test
    public void testNestedAndParallelOutputsWithNativeFilterAndSharedInstance() throws Exception {
        UUID trace = UdfInvocationTraceFixture.newTrace();
        try {
            environment.setParallelism(1);
            tableEnvironment.createTemporarySystemFunction("merged_add", new UdfInvocationTraceFixture(trace, 7));
            List<Row> rows = execute(
                    "SELECT merged_add(merged_add(`int`)), merged_add(`int`), `name` " + "FROM T1 WHERE `int` > 1");
            assertThat(rows).containsExactlyInAnyOrder(Row.of(16, 9, "a"), Row.of(16, 9, "a"));
            List<Event> events = UdfInvocationTraceFixture.snapshot(trace);
            assertThat(events.stream().filter(event -> event.getPhase() == Phase.OPEN))
                    .hasSize(1);
            assertThat(events.stream().filter(event -> event.getPhase() == Phase.CLOSE))
                    .hasSize(1);
            List<Event> evals = events.stream()
                    .filter(event -> event.getPhase() == Phase.EVAL)
                    .collect(Collectors.toList());
            assertThat(evals).hasSize(6).allSatisfy(event -> assertThat(event.isGroupCallback())
                    .isTrue());
            assertThat(evals).extracting(Event::getArgument).containsExactly(2, 9, 2, 2, 9, 2);
        } finally {
            UdfInvocationTraceFixture.removeTrace(trace);
        }
    }

    @Test
    public void testMixedNullableOutputsRemainOneRowPerInput() throws Exception {
        UUID trace = UdfInvocationTraceFixture.newTrace();
        try {
            environment.setParallelism(1);
            String data = TestValuesTableFactory.registerData(Arrays.asList(row(2, "x"), row(null, "x"), row(2, null)));
            tableEnvironment.executeSql("CREATE TABLE GROUP_NULLS (n INT, s STRING) WITH "
                    + "('connector'='values','data-id'='" + data + "','failing-source'='false')");
            tableEnvironment.createTemporarySystemFunction("merged_add", new UdfInvocationTraceFixture(trace, 7));
            List<Row> rows = execute("SELECT merged_add(n), merged_add(s) FROM GROUP_NULLS");
            assertThat(rows).containsExactlyInAnyOrder(Row.of(9, "x:7"), Row.of(null, "x:7"), Row.of(9, null));
            assertThat(UdfInvocationTraceFixture.snapshot(trace).stream()
                            .filter(event -> event.getPhase() == Phase.EVAL))
                    .hasSize(6)
                    .allSatisfy(event -> assertThat(event.isGroupCallback()).isTrue());
        } finally {
            UdfInvocationTraceFixture.removeTrace(trace);
        }
    }

    @Test
    public void testZeroBoundaryInputsPreserveRowCount() throws Exception {
        UUID trace = UdfInvocationTraceFixture.newTrace();
        try {
            environment.setParallelism(1);
            tableEnvironment.createTemporarySystemFunction("group_zero", new ZeroArgumentUdf());
            tableEnvironment.createTemporarySystemFunction("merged_add", new UdfInvocationTraceFixture(trace, 7));
            assertThat(execute("SELECT merged_add(group_zero()) FROM T1"))
                    .containsExactlyInAnyOrder(Row.of(14), Row.of(14), Row.of(14));
            assertThat(UdfInvocationTraceFixture.snapshot(trace).stream()
                            .filter(event -> event.getPhase() == Phase.EVAL))
                    .hasSize(3)
                    .allSatisfy(event -> assertThat(event.isGroupCallback()).isTrue());
        } finally {
            UdfInvocationTraceFixture.removeTrace(trace);
        }
    }

    private List<Row> execute(String sql) throws Exception {
        TableResult result = tableEnvironment.executeSql(sql);
        List<Row> rows;
        try (CloseableIterator<Row> iterator = result.collect()) {
            rows = CollectionUtil.iteratorToList(iterator);
        }
        result.getJobClient()
                .orElseThrow(() -> new IllegalStateException("Missing job client"))
                .getJobExecutionResult()
                .get();
        return rows;
    }

    public static class NativeStringFunction extends ScalarFunction {
        public String eval(String value) {
            assertThat(Arrays.stream(Thread.currentThread().getStackTrace())
                            .anyMatch(frame -> frame.getClassName().endsWith(".MergedUDTFWrapperContext")))
                    .isTrue();
            return value == null ? null : value + "x";
        }

        public String eval(String first, String second) {
            assertThat(Arrays.stream(Thread.currentThread().getStackTrace())
                            .anyMatch(frame -> frame.getClassName().endsWith(".MergedUDTFWrapperContext")))
                    .isTrue();
            return first == null || second == null ? null : first + second;
        }

        @Override
        public boolean isDeterministic() {
            return false;
        }
    }

    public static class ZeroArgumentUdf extends ScalarFunction {
        public Integer eval() {
            return 7;
        }

        @Override
        public boolean isDeterministic() {
            return false;
        }
    }
}
