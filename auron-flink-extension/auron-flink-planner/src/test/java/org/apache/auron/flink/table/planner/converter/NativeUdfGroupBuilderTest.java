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
package org.apache.auron.flink.table.planner.converter;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.auron.flink.table.function.udtf.FlinkUdfGroupPayload;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.util.FunctionUtils;
import org.apache.flink.api.common.functions.util.RuntimeUDFContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionIdentifier;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.functions.utils.ScalarSqlFunction;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import scala.Option;

/** Production dependency grouping, real payload compilation and column binding. */
public class NativeUdfGroupBuilderTest {
    private static int calls;
    private final FlinkTypeFactory types = new FlinkTypeFactory(getClass().getClassLoader(), FlinkTypeSystem.INSTANCE);
    private final RexBuilder rex = new RexBuilder(types);
    private final RelDataType type = types.createFieldTypeFromLogicalType(new IntType());
    private final RowType inputType = RowType.of(
            new LogicalType[] {new IntType(), new IntType(), new IntType(), new IntType(), new IntType()},
            new String[] {"a", "b", "c", "d", "e"});
    private final RexNode a = rex.makeInputRef(type, 0);
    private final RexNode b = rex.makeInputRef(type, 1);
    private final RexNode c = rex.makeInputRef(type, 2);
    private final RexNode d = rex.makeInputRef(type, 3);
    private final RexNode e = rex.makeInputRef(type, 4);

    @Test
    void recognizesNestedPrecomputedParallelAndRecursiveRegions() {
        assertGroups(Arrays.asList(udf(3, udf(1, a), udf(2, b))), "u1,u2,u3");
        assertGroups(Arrays.asList(add(udf(3, udf(1, multiply(a, c)), udf(2, b)), d)), "u1,u2,u3");
        assertGroups(Arrays.asList(a, add(udf(1, b), c), c, add(udf(2, b), d)), "u1,u2");
        assertGroups(Arrays.asList(udf(4, multiply(udf(3, udf(1, a), udf(2, b)), c))), "u1,u2,u3", "u4");
        assertGroups(
                Arrays.asList(udf(5, udf(3, add(udf(1, a), c), add(udf(2, b), d)), udf(4, e))), "u1,u2", "u3,u4,u5");
    }

    @Test
    void emitsTwoRealGeneratorsAcrossNativeArithmetic() throws Exception {
        PhysicalPlanNode plan =
                physical(Arrays.asList(udf(5, udf(3, add(udf(1, a), c), add(udf(2, b), d)), udf(4, e))));
        List<PhysicalPlanNode> generators = generators(plan);
        assertEquals(2, generators.size());
        FlinkUdfGroupPayload first = payload(generators.get(0));
        FlinkUdfGroupPayload second = payload(generators.get(1));
        assertEquals(2, first.inputRowType.getFieldCount());
        assertEquals(2, first.outputRowType.getFieldCount());
        assertEquals(3, second.inputRowType.getFieldCount());
        assertEquals(1, second.outputRowType.getFieldCount());
        assertTrue(generators.get(1).getGenerate().getInput().hasProjection());
        assertEquals(Collections.singletonList(57), evaluate(second, 14, 26, 5));
        assertEquals(Arrays.asList(11, 22), evaluate(first, 10, 20));
        assertEquals(Arrays.asList(null, 22), evaluate(first, null, 20));
        assertEquals(Collections.singletonList(null), evaluate(second, null, 26, 5));
    }

    @Test
    void restoresProjectionOrderAndPrunesNativeOnlyColumns() throws Exception {
        RexNode one = rex.makeExactLiteral(java.math.BigDecimal.ONE, type);
        PhysicalPlanNode plan = physical(Arrays.asList(a, add(udf(1, b), one), c, add(udf(2, b), one)));
        assertEquals(4, plan.getProjection().getExprCount());
        assertEquals(
                Arrays.asList("out0", "out1", "out2", "out3"),
                plan.getProjection().getExprNameList());
        PhysicalPlanNode generate = generators(plan).get(0);
        assertEquals(Arrays.asList("a", "c"), generate.getGenerate().getRequiredChildOutputList());
        assertEquals(1, generate.getGenerate().getGenerator().getChildCount());
        assertEquals(Arrays.asList(11, 12), evaluate(payload(generate), 10));
        NativeUdfGroupBuilder.Plan graph = identify(Arrays.asList(a, add(udf(1, b), one), c, add(udf(2, b), one)));
        assertEquals(0, graph.roots[0]);
        assertEquals(2, graph.roots[2]);
        assertEquals(1, graph.stages.get(0).inputs.size());
    }

    @Test
    void sharedIntermediateIsEvaluatedOnceByGeneratedCode() throws Exception {
        RexNode shared = udf(1, a);
        PhysicalPlanNode plan = physical(Arrays.asList(shared, udf(3, shared, udf(2, b)), add(shared, c)));
        FlinkUdfGroupPayload payload = payload(generators(plan).get(0));
        assertEquals(2, payload.outputRowType.getFieldCount());
        calls = 0;
        assertEquals(Arrays.asList(11, 36), evaluate(payload, 10, 20));
        assertEquals(3, calls, "Exporting an intermediate value must not evaluate its UDF twice");
    }

    @Test
    void distinctEqualCallsAreNotDeduplicated() throws Exception {
        PhysicalPlanNode plan = physical(Arrays.asList(udf(1, a), udf(1, a)));
        calls = 0;
        assertEquals(Arrays.asList(11, 11), evaluate(payload(generators(plan).get(0)), 10));
        assertEquals(2, calls);
    }

    @Test
    void blocksIndirectNativePathsAndCyclicContraction() {
        RexNode left = udf(1, a);
        RexNode right = udf(2, b);
        assertGroups(Arrays.asList(udf(3, left, add(left, c))), "u1", "u3");
        assertGroups(Arrays.asList(udf(3, left, add(right, c)), udf(4, right, add(left, d))), "u2", "u1,u3", "u4");
    }

    @Test
    void deepGraphsDoNotUseRecursiveRexTraversal() {
        RexNode pure = a;
        for (int i = 0; i < 1024; i++) {
            pure = udf(1, pure);
        }
        NativeUdfGroupBuilder.Plan graph = identify(Arrays.asList(pure));
        assertEquals(1, graph.stages.size());
        assertEquals(1024, graph.stages.get(0).members.size());
        RexNode alternating = a;
        for (int i = 0; i < 64; i++) {
            alternating = udf(3, add(udf(1, alternating), c), udf(2, b));
        }
        graph = identify(Arrays.asList(alternating));
        assertEquals(65, graph.stages.stream().filter(stage -> stage.group).count());
        assertEquals(64, graph.stages.stream().filter(stage -> !stage.group).count());
    }

    @Test
    void foldsConsecutiveNativeOperationsIntoOneStage() {
        RexNode chain = udf(3, udf(1, a), udf(2, b));
        for (int i = 0; i < 32; i++) {
            chain = add(multiply(chain, c), d);
        }
        NativeUdfGroupBuilder.Plan graph = identify(Arrays.asList(udf(4, chain)));
        assertEquals(3, graph.stages.size());
        assertEquals(64, graph.stages.get(1).members.size());
        assertFalse(graph.stages.get(1).group);
    }

    @Test
    void rejectsConditionalAndCrossStageInstanceSharing() {
        RexNode conditional =
                rex.makeCall(type, SqlStdOperatorTable.CASE, Arrays.asList(rex.makeLiteral(true), udf(1, a), b));
        assertFalse(NativeUdfGroupBuilder.tryBuild(
                        new Configuration(),
                        Arrays.asList(conditional, udf(2, b)),
                        null,
                        inputType,
                        RowType.of(new IntType(), new IntType()))
                .isPresent());
        RexNode repeated = udf(1, multiply(udf(3, udf(1, a), udf(2, b)), c));
        assertFalse(NativeUdfGroupBuilder.tryBuild(
                        new Configuration(),
                        Collections.singletonList(repeated),
                        null,
                        inputType,
                        RowType.of(new IntType()))
                .isPresent());
    }

    private NativeUdfGroupBuilder.Plan identify(List<RexNode> expressions) {
        return NativeUdfGroupBuilder.identify(expressions, inputType, getClass().getClassLoader());
    }

    private void assertGroups(List<RexNode> expressions, String... expected) {
        NativeUdfGroupBuilder.Plan graph = identify(expressions);
        List<String> actual = new ArrayList<>();
        Set<Integer> ready = new LinkedHashSet<>();
        for (int i = 0; i < graph.nodes.size(); i++) {
            if (!(graph.nodes.get(i).expression instanceof RexCall)) {
                ready.add(i);
            }
        }
        for (NativeUdfGroupBuilder.Stage stage : graph.stages) {
            assertTrue(ready.containsAll(stage.inputs));
            ready.addAll(stage.outputs);
            if (stage.group) {
                Set<String> names = new TreeSet<>();
                for (int member : stage.members) {
                    names.add(((RexCall) graph.nodes.get(member).expression)
                            .getOperator()
                            .getName());
                }
                actual.add(String.join(",", names));
            }
        }
        assertEquals(Arrays.asList(expected), actual);
    }

    private PhysicalPlanNode physical(List<RexNode> projection) {
        List<RowType.RowField> fields = new ArrayList<>();
        for (int i = 0; i < projection.size(); i++) {
            fields.add(new RowType.RowField("out" + i, new IntType()));
        }
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        return NativeUdfGroupBuilder.tryBuild(config, projection, null, inputType, new RowType(fields))
                .orElseThrow(() -> new AssertionError("Production grouping rejected"));
    }

    private static List<PhysicalPlanNode> generators(PhysicalPlanNode plan) {
        List<PhysicalPlanNode> result = new ArrayList<>();
        while (!plan.hasFfiReader()) {
            if (plan.hasGenerate()) {
                result.add(0, plan);
                plan = plan.getGenerate().getInput();
            } else if (plan.hasProjection()) {
                plan = plan.getProjection().getInput();
            } else {
                plan = plan.getFilter().getInput();
            }
        }
        return result;
    }

    private FlinkUdfGroupPayload payload(PhysicalPlanNode generate) throws Exception {
        return FlinkUdfGroupPayload.decode(
                ByteBuffer.wrap(generate.getGenerate()
                        .getGenerator()
                        .getUdtf()
                        .getSerialized()
                        .toByteArray()),
                getClass().getClassLoader());
    }

    private List<Integer> evaluate(FlinkUdfGroupPayload payload, Integer... inputs) throws Exception {
        FlatMapFunction<RowData, RowData> function =
                payload.generatedFunction.newInstance(getClass().getClassLoader());
        FunctionUtils.setFunctionRuntimeContext(
                function,
                new RuntimeUDFContext(
                        new TaskInfo("local-group", 1, 0, 1, 0),
                        getClass().getClassLoader(),
                        new ExecutionConfig(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null));
        List<Integer> outputs = new ArrayList<>();
        FunctionUtils.openFunction(function, new Configuration());
        try {
            function.flatMap(GenericRowData.of((Object[]) inputs), new Collector<RowData>() {
                @Override
                public void collect(RowData row) {
                    for (int i = 0; i < row.getArity(); i++) {
                        outputs.add(row.isNullAt(i) ? null : row.getInt(i));
                    }
                }

                @Override
                public void close() {}
            });
        } finally {
            FunctionUtils.closeFunction(function);
        }
        return outputs;
    }

    private RexNode udf(int id, RexNode... arguments) {
        String name = "u" + id;
        return rex.makeCall(
                type,
                new ScalarSqlFunction(FunctionIdentifier.of(name), name, new TestUdf(id), types, Option.empty()),
                Arrays.asList(arguments));
    }

    private RexNode add(RexNode left, RexNode right) {
        return rex.makeCall(type, SqlStdOperatorTable.PLUS, Arrays.asList(left, right));
    }

    private RexNode multiply(RexNode left, RexNode right) {
        return rex.makeCall(type, SqlStdOperatorTable.MULTIPLY, Arrays.asList(left, right));
    }

    public static class TestUdf extends ScalarFunction {
        private final int id;

        public TestUdf(int id) {
            this.id = id;
        }

        public Integer eval(Integer value) {
            calls++;
            return value == null ? null : value + id;
        }

        public Integer eval(Integer left, Integer right) {
            calls++;
            return left == null || right == null ? null : left + right + id;
        }
    }
}
