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
package org.apache.auron.flink.table.planner.codegen;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.auron.flink.arrow.FlinkArrowReader;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.arrow.FlinkArrowWriter;
import org.apache.auron.flink.runtime.operator.AuronPlanTreeRewriter;
import org.apache.auron.flink.table.function.udtf.FlinkUdfGroupPayload;
import org.apache.auron.flink.table.function.udtf.FlinkUdtfLifecycle;
import org.apache.auron.flink.table.function.udtf.FlinkUdtfToken;
import org.apache.auron.flink.table.function.udtf.UdtfRegistry;
import org.apache.auron.flink.table.planner.converter.NativePlanFusionBuilder;
import org.apache.auron.functions.AuronUDTFWrapperContext;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.TaskInfo;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.util.FunctionUtils;
import org.apache.flink.api.common.functions.util.RuntimeUDFContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.ContextResolvedFunction;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.FunctionIdentifier;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.calcite.RexFactory;
import org.apache.flink.table.planner.codegen.CalcCodeGenerator$;
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction;
import org.apache.flink.table.planner.functions.utils.ScalarSqlFunction;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.runtime.generated.GeneratedFunction;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import scala.Option;

/** Exercises Flink's real Calc codegen without an Auron plan, Arrow or the native engine. */
public class UdfGroupCodegenTest {
    private static final LogicalType INT = new IntType(false);
    private static final List<String> OPENED = new ArrayList<>();
    private static final List<String> CALLED = new ArrayList<>();
    private static final List<String> CLOSED = new ArrayList<>();
    private static final FlinkTypeFactory TYPE_FACTORY =
            new FlinkTypeFactory(UdfGroupCodegenTest.class.getClassLoader(), FlinkTypeSystem.INSTANCE);
    private static final RexBuilder REX_BUILDER = new RexBuilder(TYPE_FACTORY);
    private static final RelDataType INT_TYPE = TYPE_FACTORY.createFieldTypeFromLogicalType(INT);

    @Test
    void unboxesEachUniqueInputOnceForSharedAndIndependentParallelUdfs() throws Exception {
        DataTypeFactory dataTypes = ((TableEnvironmentImpl)
                        TableEnvironment.create(EnvironmentSettings.inStreamingMode()))
                .getCatalogManager()
                .getDataTypeFactory();
        for (LogicalType type : Arrays.asList(new IntType(), new VarCharType(VarCharType.MAX_LENGTH))) {
            boolean text = type instanceof VarCharType;
            for (boolean shared : new boolean[] {true, false}) {
                int fields = shared ? 1 : 3;
                LogicalType[] inputTypes = new LogicalType[fields];
                Arrays.fill(inputTypes, type);
                List<RexNode> projection = new ArrayList<>();
                for (int i = 0; i < 3; i++) {
                    RexNode ref =
                            REX_BUILDER.makeInputRef(TYPE_FACTORY.createFieldTypeFromLogicalType(type), shared ? 0 : i);
                    projection.add(bridgeCall(
                            dataTypes, "call_" + i, text ? new StringSuffix() : new BridgeIncrement(), type, ref));
                }
                PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                                new Configuration(),
                                projection,
                                null,
                                RowType.of(inputTypes),
                                RowType.of(type, type, type),
                                NativePlanFusionBuilder.UdfConversion.ENABLED)
                        .get();
                assertTrue(
                        plan.getProjection().getInput().hasGenerate(),
                        "Expected merged group: " + type + ", shared=" + shared);
                FlinkUdfGroupPayload payload = FlinkUdfGroupPayload.decode(
                        ByteBuffer.wrap(plan.getProjection()
                                .getInput()
                                .getGenerate()
                                .getGenerator()
                                .getUdtf()
                                .getSerialized()
                                .toByteArray()),
                        getClass().getClassLoader());
                assertEquals(fields, payload.inputRowType.getFieldCount());
                FlatMapFunction<RowData, RowData> function =
                        payload.generatedFunction.newInstance(getClass().getClassLoader());
                FunctionUtils.setFunctionRuntimeContext(
                        function,
                        new RuntimeUDFContext(
                                new TaskInfo("input-getter-count", 1, 0, 1, 0),
                                getClass().getClassLoader(),
                                new ExecutionConfig(),
                                Collections.emptyMap(),
                                Collections.emptyMap(),
                                null));
                FunctionUtils.openFunction(function, new Configuration());
                try {
                    for (boolean allNull : new boolean[] {false, true}) {
                        GenericRowData values = new GenericRowData(fields);
                        for (int i = 0; i < fields; i++) {
                            values.setField(i, allNull ? null : text ? StringData.fromString("value") : 7);
                        }
                        int[] nullChecks = new int[fields];
                        int[] getters = new int[fields];
                        RowData counting = (RowData) java.lang.reflect.Proxy.newProxyInstance(
                                getClass().getClassLoader(), new Class<?>[] {RowData.class}, (proxy, method, args) -> {
                                    if (method.getName().equals("isNullAt")) {
                                        nullChecks[(int) args[0]]++;
                                    } else if (method.getName().equals("getString")
                                            || method.getName().equals("getInt")) {
                                        getters[(int) args[0]]++;
                                    }
                                    return method.invoke(values, args);
                                });
                        int[] emitted = {0};
                        function.flatMap(counting, new Collector<RowData>() {
                            @Override
                            public void collect(RowData row) {
                                emitted[0]++;
                                for (int i = 0; i < 3; i++) {
                                    assertEquals(allNull, row.isNullAt(i));
                                    if (!allNull) {
                                        assertEquals(
                                                text ? "valuex" : 8,
                                                text ? row.getString(i).toString() : row.getInt(i));
                                    }
                                }
                            }

                            @Override
                            public void close() {}
                        });
                        assertEquals(1, emitted[0]);
                        for (int i = 0; i < fields; i++) {
                            assertEquals(1, nullChecks[i], "One null check per unique input field");
                            assertEquals(allNull ? 0 : 1, getters[i], "One getter per non-null input field");
                        }
                    }
                } finally {
                    FunctionUtils.closeFunction(function);
                }
            }
        }
    }

    @Test
    void borrowsStringInputsForFanInWithoutChangingNullOrUnicodeResults() throws Exception {
        DataTypeFactory dataTypes = ((TableEnvironmentImpl)
                        TableEnvironment.create(EnvironmentSettings.inStreamingMode()))
                .getCatalogManager()
                .getDataTypeFactory();
        LogicalType textType = new VarCharType(VarCharType.MAX_LENGTH);
        RelDataType rexType = TYPE_FACTORY.createFieldTypeFromLogicalType(textType);
        RexNode a = REX_BUILDER.makeInputRef(rexType, 0);
        RexNode b = REX_BUILDER.makeInputRef(rexType, 1);
        RexNode left = bridgeCall(dataTypes, "suffix_a", new StringSuffix(), textType, a);
        RexNode right = bridgeCall(dataTypes, "suffix_b", new StringSuffix(), textType, b);
        RexNode merged = bridgeCall(dataTypes, "concat", new StringFanIn(), textType, left, right);
        PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        new Configuration(),
                        Collections.singletonList(merged),
                        null,
                        RowType.of(textType, textType),
                        RowType.of(textType),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        FlinkUdfGroupPayload payload = FlinkUdfGroupPayload.decode(
                ByteBuffer.wrap(plan.getProjection()
                        .getInput()
                        .getGenerate()
                        .getGenerator()
                        .getUdtf()
                        .getSerialized()
                        .toByteArray()),
                getClass().getClassLoader());
        assertFalse(payload.generatedFunction.getCode().contains(".copy("));
        FlatMapFunction<RowData, RowData> function =
                payload.generatedFunction.newInstance(getClass().getClassLoader());
        FunctionUtils.setFunctionRuntimeContext(
                function,
                new RuntimeUDFContext(
                        new TaskInfo("string-fan-in", 1, 0, 1, 0),
                        getClass().getClassLoader(),
                        new ExecutionConfig(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null));
        List<String> outputs = new ArrayList<>();
        Collector<RowData> collector = new Collector<RowData>() {
            @Override
            public void collect(RowData row) {
                outputs.add(row.isNullAt(0) ? null : row.getString(0).toString());
            }

            @Override
            public void close() {}
        };
        FunctionUtils.openFunction(function, new Configuration());
        try {
            for (String[] values : new String[][] {{"a", "b"}, {"中文", "😀"}, {null, "b"}, {"a", null}}) {
                GenericRowData input = GenericRowData.of(
                        values[0] == null ? null : StringData.fromString(values[0]),
                        values[1] == null ? null : StringData.fromString(values[1]));
                function.flatMap(input, collector);
                if (values[0] != null) {
                    assertEquals(values[0], input.getString(0).toString());
                }
            }
        } finally {
            FunctionUtils.closeFunction(function);
        }
        assertEquals(Arrays.asList("axbx", "中文x😀x", null, null), outputs);
    }

    @Test
    void retainsInputCopyWhenUdfAcceptsInternalStringData() throws Exception {
        DataTypeFactory dataTypes = ((TableEnvironmentImpl)
                        TableEnvironment.create(EnvironmentSettings.inStreamingMode()))
                .getCatalogManager()
                .getDataTypeFactory();
        LogicalType textType = new VarCharType(VarCharType.MAX_LENGTH);
        RexNode input = REX_BUILDER.makeInputRef(TYPE_FACTORY.createFieldTypeFromLogicalType(textType), 0);
        RexNode internal = bridgeCall(dataTypes, "internal_string", new InternalStringEcho(), textType, input);
        RexNode outer = bridgeCall(dataTypes, "suffix", new StringSuffix(), textType, internal);
        PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        new Configuration(),
                        Collections.singletonList(outer),
                        null,
                        RowType.of(textType),
                        RowType.of(textType),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        FlinkUdfGroupPayload payload = FlinkUdfGroupPayload.decode(
                ByteBuffer.wrap(plan.getProjection()
                        .getInput()
                        .getGenerate()
                        .getGenerator()
                        .getUdtf()
                        .getSerialized()
                        .toByteArray()),
                getClass().getClassLoader());
        assertTrue(payload.generatedFunction.getCode().contains(".copy("));
        FlatMapFunction<RowData, RowData> function =
                payload.generatedFunction.newInstance(getClass().getClassLoader());
        FunctionUtils.setFunctionRuntimeContext(
                function,
                new RuntimeUDFContext(
                        new TaskInfo("internal-string", 1, 0, 1, 0),
                        getClass().getClassLoader(),
                        new ExecutionConfig(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null));
        FunctionUtils.openFunction(function, new Configuration());
        try {
            GenericRowData row = GenericRowData.of(StringData.fromString("中文😀"));
            function.flatMap(row, new Collector<RowData>() {
                @Override
                public void collect(RowData row) {
                    assertEquals("中文😀x", row.getString(0).toString());
                }

                @Override
                public void close() {}
            });
            assertEquals("中文😀", row.getString(0).toString(), "Mutable UDF argument must not alias the input");
        } finally {
            FunctionUtils.closeFunction(function);
        }
    }

    public static class StringSuffix extends ScalarFunction {
        public String eval(String value) {
            return value == null ? null : value + "x";
        }
    }

    public static class StringFanIn extends ScalarFunction {
        public String eval(String first, String second) {
            return first == null || second == null ? null : first + second;
        }
    }

    public static class InternalStringEcho extends ScalarFunction {
        public String eval(@DataTypeHint(value = "STRING", bridgedTo = StringData.class) StringData value) {
            if (value == null) {
                return null;
            }
            String original = value.toString();
            ((BinaryStringData) value).setJavaObject("modified");
            return original;
        }
    }

    @Test
    void generatesSerializedBridgingFunctionsWithMixedTypesAndNulls() throws Exception {
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        DataTypeFactory dataTypes = ((TableEnvironmentImpl)
                        TableEnvironment.create(EnvironmentSettings.inStreamingMode()))
                .getCatalogManager()
                .getDataTypeFactory();
        RowType inputType = RowType.of(new IntType(), new VarCharType(VarCharType.MAX_LENGTH));
        RowType outputType = RowType.of(new IntType(), new VarCharType(VarCharType.MAX_LENGTH));
        RexNode number = REX_BUILDER.makeInputRef(TYPE_FACTORY.createFieldTypeFromLogicalType(new IntType()), 0);
        RexNode text = REX_BUILDER.makeInputRef(
                TYPE_FACTORY.createFieldTypeFromLogicalType(new VarCharType(VarCharType.MAX_LENGTH)), 1);
        BridgeIncrement increment = new BridgeIncrement();
        RexNode nested = bridgeCall(
                dataTypes,
                "bridge_inc",
                increment,
                new IntType(),
                bridgeCall(dataTypes, "bridge_inc", increment, new IntType(), number));
        RexNode mixed = bridgeCall(
                dataTypes, "bridge_text", new BridgeText(), new VarCharType(VarCharType.MAX_LENGTH), text, number);
        PhysicalPlanNode groupedPlan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Arrays.asList(nested, mixed),
                        null,
                        inputType,
                        outputType,
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        assertTrue(groupedPlan.getProjection().getInput().hasGenerate());
        assertEquals(
                2,
                groupedPlan
                        .getProjection()
                        .getInput()
                        .getGenerate()
                        .getGenerator()
                        .getChildCount());
        GeneratedFunction<FlatMapFunction<RowData, RowData>> generated = CalcCodeGenerator$.MODULE$.generateFunction(
                inputType,
                "AuronBridgingProbe",
                outputType,
                GenericRowData.class,
                JavaScalaConversionUtil.toScala(Arrays.asList(nested, mixed)),
                Option.empty(),
                config,
                getClass().getClassLoader());
        byte[] bytes = new FlinkUdfGroupPayload("bridging", generated, inputType, outputType).encode();
        ClassLoader runtimeOnlyLoader = new ClassLoader(getClass().getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("org.apache.flink.table.planner.") || name.startsWith("org.apache.calcite.")) {
                    throw new ClassNotFoundException("Planner classes are unavailable in tasks: " + name);
                }
                return super.loadClass(name, resolve);
            }
        };
        FlinkUdfGroupPayload restored = FlinkUdfGroupPayload.decode(ByteBuffer.wrap(bytes), runtimeOnlyLoader);
        FlatMapFunction<RowData, RowData> function = restored.generatedFunction.newInstance(runtimeOnlyLoader);
        FunctionUtils.setFunctionRuntimeContext(
                function,
                new RuntimeUDFContext(
                        new TaskInfo("Bridging", 1, 0, 1, 0),
                        runtimeOnlyLoader,
                        new ExecutionConfig(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null));
        List<RowData> results = new ArrayList<>();
        Collector<RowData> out = new Collector<RowData>() {
            @Override
            public void collect(RowData row) {
                results.add(org.apache.flink.table.runtime.typeutils.InternalSerializers.create(outputType)
                        .copy(row));
            }

            @Override
            public void close() {}
        };
        try {
            FunctionUtils.openFunction(function, config);
            function.flatMap(GenericRowData.of(2, StringData.fromString("x")), out);
            function.flatMap(GenericRowData.of(null, StringData.fromString("x")), out);
            function.flatMap(GenericRowData.of(2, null), out);
        } finally {
            FunctionUtils.closeFunction(function);
        }
        assertEquals(3, results.size());
        assertEquals(4, results.get(0).getInt(0));
        assertEquals("x:2", results.get(0).getString(1).toString());
        assertTrue(results.get(1).isNullAt(0) && results.get(1).isNullAt(1));
        assertEquals(4, results.get(2).getInt(0));
        assertTrue(results.get(2).isNullAt(1));
    }

    private static RexNode bridgeCall(
            DataTypeFactory dataTypes,
            String name,
            ScalarFunction function,
            LogicalType resultType,
            RexNode... operands) {
        RexFactory rexFactory = new RexFactory(
                TYPE_FACTORY,
                () -> {
                    throw new UnsupportedOperationException("SQL parsing is not used by this scalar probe");
                },
                () -> {
                    throw new UnsupportedOperationException("SQL parsing is not used by this scalar probe");
                },
                planner -> {
                    throw new UnsupportedOperationException("SQL parsing is not used by this scalar probe");
                });
        BridgingSqlFunction operator = BridgingSqlFunction.of(
                dataTypes,
                TYPE_FACTORY,
                rexFactory,
                SqlKind.OTHER_FUNCTION,
                ContextResolvedFunction.temporary(FunctionIdentifier.of(name), function),
                function.getTypeInference(dataTypes));
        return REX_BUILDER.makeCall(
                TYPE_FACTORY.createFieldTypeFromLogicalType(resultType), operator, Arrays.asList(operands));
    }

    public static class BridgeIncrement extends ScalarFunction {
        public Integer eval(Integer value) {
            return value == null ? null : value + 1;
        }
    }

    public static class BridgeText extends ScalarFunction {
        public String eval(String value, Integer number) {
            return value == null || number == null ? null : value + ":" + number;
        }
    }

    @Test
    void buildsGenerateSerializesBindsAndExecutesArrowCallback() throws Exception {
        OPENED.clear();
        CALLED.clear();
        CLOSED.clear();
        new java.io.File(System.getProperty("java.io.tmpdir")).mkdirs();
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        RowType inputType = RowType.of(INT, INT, INT, INT, INT);
        RowType outputType = RowType.of(INT, INT, INT);
        RexNode a = REX_BUILDER.makeInputRef(INT_TYPE, 0);
        RexNode b = REX_BUILDER.makeInputRef(INT_TYPE, 1);
        RexNode c = REX_BUILDER.makeInputRef(INT_TYPE, 2);
        RexNode d = REX_BUILDER.makeInputRef(INT_TYPE, 3);
        RexNode e = REX_BUILDER.makeInputRef(INT_TYPE, 4);
        RexNode first = udfCall(
                "udf5",
                new Udf5(),
                udfCall("udf3", new Udf3(), udfCall("udf1", new Udf1(), a), udfCall("udf2", new Udf2(), b), c),
                udfCall("udf4", new Udf4(), d));
        RexNode second = udfCall("udf6", new Udf6(), e);
        RexNode condition = REX_BUILDER.makeCall(
                SqlStdOperatorTable.GREATER_THAN, e, REX_BUILDER.makeExactLiteral(java.math.BigDecimal.ZERO, INT_TYPE));
        PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Arrays.asList(first, second, e),
                        condition,
                        inputType,
                        outputType,
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        assertTrue(plan.getProjection().getInput().hasGenerate());
        assertTrue(plan.getProjection().getInput().getGenerate().getInput().hasFilter());
        assertEquals(
                5, plan.getProjection().getInput().getGenerate().getGenerator().getChildCount());
        assertEquals(2, plan.getProjection().getInput().getGenerate().getGeneratorOutputCount());
        assertEquals(
                Collections.singletonList("f4"),
                plan.getProjection().getInput().getGenerate().getRequiredChildOutputList());
        assertEquals(1, plan.getProjection().getExpr(0).getColumn().getIndex());
        assertEquals(2, plan.getProjection().getExpr(1).getColumn().getIndex());
        assertEquals(0, plan.getProjection().getExpr(2).getColumn().getIndex());
        assertTrue(AuronPlanTreeRewriter.collectUdfPayloads(plan).isEmpty());
        assertTrue(AuronPlanTreeRewriter.rewriteFfiReaderLeaf(plan, node -> node, "unexpected: ")
                .getProjection()
                .getInput()
                .hasGenerate());
        ByteBuffer bytes = plan.getProjection()
                .getInput()
                .getGenerate()
                .getGenerator()
                .getUdtf()
                .getSerialized()
                .asReadOnlyByteBuffer();
        FlinkUdfGroupPayload payload =
                FlinkUdfGroupPayload.decode(bytes, getClass().getClassLoader());
        assertEquals(0, bytes.position());
        assertEquals(5, payload.inputRowType.getFieldCount());
        assertTrue(OPENED.isEmpty(), "Planner must not open UDFs");
        RuntimeUDFContext runtimeContext = new RuntimeUDFContext(
                new TaskInfo("Group", 1, 0, 1, 0),
                getClass().getClassLoader(),
                new ExecutionConfig(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                null);
        FlinkUdtfToken token;
        try (FlinkUdtfLifecycle lifecycle = new FlinkUdtfLifecycle()) {
            PhysicalPlanNode bound = lifecycle.openAndBind(plan, runtimeContext);
            token = FlinkUdtfToken.decode(bound.getProjection()
                    .getInput()
                    .getGenerate()
                    .getGenerator()
                    .getUdtf()
                    .getSerialized()
                    .asReadOnlyByteBuffer());
            AuronUDTFWrapperContext context = UdtfRegistry.lookup(token);
            DictionaryProvider dictionaries = new DictionaryProvider.MapDictionaryProvider();
            RowType ffiType = RowType.of(
                    new LogicalType[] {INT, payload.outputRowType.copy(false)}, new String[] {"id", "element"});
            try (VectorSchemaRoot input = VectorSchemaRoot.create(
                            FlinkArrowUtils.toArrowSchema(payload.inputRowType), FlinkArrowUtils.getRootAllocator());
                    VectorSchemaRoot output = VectorSchemaRoot.create(
                            FlinkArrowUtils.toArrowSchema(ffiType), FlinkArrowUtils.getRootAllocator());
                    ArrowArray inputArray = ArrowArray.allocateNew(FlinkArrowUtils.getRootAllocator());
                    ArrowArray outputArray = ArrowArray.allocateNew(FlinkArrowUtils.getRootAllocator())) {
                FlinkArrowWriter writer = FlinkArrowWriter.create(input, payload.inputRowType, 2, 0);
                writer.write(GenericRowData.of(1, 2, 3, 4, 5));
                writer.write(GenericRowData.of(2, 3, 4, 5, 6));
                writer.finish();
                Data.exportVectorSchemaRoot(FlinkArrowUtils.getRootAllocator(), input, dictionaries, inputArray);
                context.evalStart(inputArray.memoryAddress());
                assertEquals(2, context.evalLoop(outputArray.memoryAddress()));
                Data.importIntoVectorSchemaRoot(FlinkArrowUtils.getRootAllocator(), outputArray, output, dictionaries);
                FlinkArrowReader reader = FlinkArrowReader.create(output, ffiType);
                assertEquals(27, reader.read(0).getRow(1, 2).getInt(0));
                assertEquals(105, reader.read(0).getRow(1, 2).getInt(1));
                assertEquals(52, reader.read(1).getRow(1, 2).getInt(0));
                assertEquals(106, reader.read(1).getRow(1, 2).getInt(1));
            }
            List<String> expected = Arrays.asList("Udf1", "Udf2", "Udf3", "Udf4", "Udf5", "Udf6");
            assertEquals(expected, OPENED);
            List<String> twice = new ArrayList<>(expected);
            twice.addAll(expected);
            assertEquals(twice, CALLED);
            lifecycle.stop();
            assertThrows(IllegalStateException.class, () -> context.evalLoop(0));
        }
        assertEquals(OPENED, CLOSED);
        assertThrows(IllegalStateException.class, () -> UdtfRegistry.lookup(token));
    }

    @Test
    void prunesOnlyUnusedOutputsAndRebindsReorderedDuplicateColumns() {
        RexNode a = REX_BUILDER.makeInputRef(INT_TYPE, 0);
        RexNode b = REX_BUILDER.makeInputRef(INT_TYPE, 1);
        RexNode c = REX_BUILDER.makeInputRef(INT_TYPE, 2);
        PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        new Configuration(),
                        Arrays.asList(
                                c,
                                udfCall("first", new Udf1(), a),
                                a,
                                c,
                                REX_BUILDER.makeExactLiteral(java.math.BigDecimal.ONE, INT_TYPE),
                                udfCall("second", new Udf2(), c)),
                        REX_BUILDER.makeCall(
                                SqlStdOperatorTable.GREATER_THAN,
                                b,
                                REX_BUILDER.makeExactLiteral(java.math.BigDecimal.ZERO, INT_TYPE)),
                        RowType.of(INT, INT, INT),
                        RowType.of(INT, INT, INT, INT, INT, INT),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        org.apache.auron.protobuf.GenerateExecNode generate =
                plan.getProjection().getInput().getGenerate();
        assertEquals(Arrays.asList("f2", "f0"), generate.getRequiredChildOutputList());
        assertTrue(generate.getInput().hasFilter(), "Filter must remain before Generate");
        assertEquals(0, generate.getGenerator().getChild(0).getColumn().getIndex());
        assertEquals(2, generate.getGenerator().getChild(1).getColumn().getIndex());
        assertEquals(0, plan.getProjection().getExpr(0).getColumn().getIndex());
        assertEquals(2, plan.getProjection().getExpr(1).getColumn().getIndex());
        assertEquals(1, plan.getProjection().getExpr(2).getColumn().getIndex());
        assertEquals(0, plan.getProjection().getExpr(3).getColumn().getIndex());
        assertEquals(3, plan.getProjection().getExpr(5).getColumn().getIndex());
    }

    @Test
    void preservesSharedInstanceAndRebindsNonConsecutiveInputsInOccurrenceOrder() throws Exception {
        OPENED.clear();
        CALLED.clear();
        CLOSED.clear();
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        Udf1 shared = new Udf1();
        RexNode c = REX_BUILDER.makeInputRef(INT_TYPE, 2);
        RexNode a = REX_BUILDER.makeInputRef(INT_TYPE, 0);
        PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Arrays.asList(udfCall("udf1", shared, c), udfCall("udf1", shared, a)),
                        null,
                        RowType.of(INT, INT, INT),
                        RowType.of(INT, INT),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        org.apache.auron.protobuf.Generator generator =
                plan.getProjection().getInput().getGenerate().getGenerator();
        assertEquals(0, plan.getProjection().getInput().getGenerate().getRequiredChildOutputCount());
        assertEquals(0, plan.getProjection().getExpr(0).getColumn().getIndex());
        assertEquals(1, plan.getProjection().getExpr(1).getColumn().getIndex());
        assertEquals(2, generator.getChildCount());
        assertEquals(2, generator.getChild(0).getColumn().getIndex());
        assertEquals(0, generator.getChild(1).getColumn().getIndex());
        FlinkUdfGroupPayload payload = FlinkUdfGroupPayload.decode(
                generator.getUdtf().getSerialized().asReadOnlyByteBuffer(),
                getClass().getClassLoader());
        FlatMapFunction<RowData, RowData> function =
                payload.generatedFunction.newInstance(getClass().getClassLoader());
        FunctionUtils.setFunctionRuntimeContext(
                function,
                new RuntimeUDFContext(
                        new TaskInfo("Shared", 1, 0, 1, 0),
                        getClass().getClassLoader(),
                        new ExecutionConfig(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null));
        try {
            FunctionUtils.openFunction(function, config);
            function.flatMap(GenericRowData.of(30, 10), new Collector<RowData>() {
                @Override
                public void collect(RowData row) {
                    assertEquals(31, row.getInt(0));
                    assertEquals(11, row.getInt(1));
                }

                @Override
                public void close() {}
            });
        } finally {
            FunctionUtils.closeFunction(function);
        }
        assertEquals(Collections.singletonList("Udf1"), OPENED);
        assertEquals(Arrays.asList("Udf1", "Udf1"), CALLED);
        assertEquals(OPENED, CLOSED);
    }

    @Test
    void keepsScalarFallbackAtOrdinaryExpressionAndConditionBoundaries() {
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        RexNode a = REX_BUILDER.makeInputRef(INT_TYPE, 0);
        RexNode inner = udfCall("udf1", new Udf1(), a);
        RexNode barrier = REX_BUILDER.makeCall(SqlStdOperatorTable.PLUS, inner, a);
        RexNode outer = udfCall("udf2", new Udf2(), barrier);
        PhysicalPlanNode plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Collections.singletonList(outer),
                        null,
                        RowType.of(INT),
                        RowType.of(INT),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        assertFalse(plan.getProjection().getInput().hasGenerate());
        assertEquals(2, AuronPlanTreeRewriter.collectUdfPayloads(plan).size());
        RexNode condition = REX_BUILDER.makeCall(SqlStdOperatorTable.GREATER_THAN, inner, a);
        plan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Arrays.asList(inner, outer),
                        condition,
                        RowType.of(INT),
                        RowType.of(INT, INT),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        assertFalse(plan.getProjection().getInput().hasGenerate());
    }

    @Test
    void keepsScalarFallbackForLiteralArgumentsAndSingleCalls() {
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        RexNode a = REX_BUILDER.makeInputRef(INT_TYPE, 0);
        RexNode inner = udfCall("udf1", new Udf1(), REX_BUILDER.makeExactLiteral(java.math.BigDecimal.ONE, INT_TYPE));
        PhysicalPlanNode literalPlan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Collections.singletonList(udfCall("udf2", new Udf2(), inner)),
                        null,
                        RowType.of(INT),
                        RowType.of(INT),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        assertFalse(literalPlan.getProjection().getInput().hasGenerate());
        assertEquals(2, AuronPlanTreeRewriter.collectUdfPayloads(literalPlan).size());
        PhysicalPlanNode singlePlan = NativePlanFusionBuilder.buildNativeCalcPlan(
                        config,
                        Collections.singletonList(udfCall("udf1", new Udf1(), a)),
                        null,
                        RowType.of(INT),
                        RowType.of(INT),
                        NativePlanFusionBuilder.UdfConversion.ENABLED)
                .get();
        assertFalse(singlePlan.getProjection().getInput().hasGenerate());
        assertEquals(1, AuronPlanTreeRewriter.collectUdfPayloads(singlePlan).size());
    }

    @Test
    void generatesAndExecutesNestedUdfsWithLifecycleAndOneRowPerInput() throws Exception {
        OPENED.clear();
        CALLED.clear();
        CLOSED.clear();
        ClassLoader classLoader = getClass().getClassLoader();
        Configuration config = new Configuration();
        config.setString("table.local-time-zone", "UTC");
        RowType inputType = RowType.of(INT, INT, INT, INT, INT);
        RowType outputType = RowType.of(INT, INT);

        RexNode a = REX_BUILDER.makeInputRef(INT_TYPE, 0);
        RexNode b = REX_BUILDER.makeInputRef(INT_TYPE, 1);
        RexNode c = REX_BUILDER.makeInputRef(INT_TYPE, 2);
        RexNode d = REX_BUILDER.makeInputRef(INT_TYPE, 3);
        RexNode e = REX_BUILDER.makeInputRef(INT_TYPE, 4);
        RexNode r0 = udfCall("udf1", new Udf1(), a);
        RexNode r1 = udfCall("udf2", new Udf2(), b);
        RexNode r2 = udfCall("udf3", new Udf3(), r0, r1, c);
        RexNode r3 = udfCall("udf4", new Udf4(), d);
        RexNode r4 = udfCall("udf5", new Udf5(), r2, r3);
        RexNode r5 = udfCall("udf6", new Udf6(), e);

        // The package-scoped Scala method has no Java static forwarder in Flink 1.18.
        GeneratedFunction<FlatMapFunction<RowData, RowData>> generated = CalcCodeGenerator$.MODULE$.generateFunction(
                inputType,
                "AuronUdfGroupProbe",
                outputType,
                GenericRowData.class,
                JavaScalaConversionUtil.toScala(Arrays.asList(r4, r5)),
                Option.<RexNode>empty(),
                config,
                classLoader);
        assertFalse(generated.getCode().isEmpty());
        Files.createDirectories(Paths.get("target"));
        Files.write(
                Paths.get("target", "udf-group-codegen.java"),
                generated.getCode().getBytes(StandardCharsets.UTF_8));

        // This compiles the generated Java with Flink's own runtime compiler.
        ClassLoader runtimeOnlyLoader = new ClassLoader(classLoader) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("org.apache.flink.table.planner.") || name.startsWith("org.apache.calcite.")) {
                    throw new ClassNotFoundException("Planner classes are unavailable in task runtime: " + name);
                }
                return super.loadClass(name, resolve);
            }
        };
        byte[] serialized = new FlinkUdfGroupPayload("probe", generated, inputType, outputType).encode();
        FlinkUdfGroupPayload restored = FlinkUdfGroupPayload.decode(ByteBuffer.wrap(serialized), runtimeOnlyLoader);
        FlatMapFunction<RowData, RowData> function = restored.generatedFunction.newInstance(runtimeOnlyLoader);
        RuntimeUDFContext runtimeContext = new RuntimeUDFContext(
                new TaskInfo("AuronUdfGroupProbe", 1, 0, 1, 0),
                classLoader,
                new ExecutionConfig(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                null);
        FunctionUtils.setFunctionRuntimeContext(function, runtimeContext);

        List<GenericRowData> outputs = new ArrayList<>();
        Collector<RowData> collector = new Collector<RowData>() {
            @Override
            public void collect(RowData row) {
                assertEquals(2, row.getArity());
                assertFalse(row.isNullAt(0));
                assertFalse(row.isNullAt(1));
                // The generated function reuses its output row: consume/copy it immediately.
                outputs.add(GenericRowData.of(row.getInt(0), row.getInt(1)));
            }

            @Override
            public void close() {}
        };
        List<String> expectedOrder = Arrays.asList("Udf1", "Udf2", "Udf3", "Udf4", "Udf5", "Udf6");
        try {
            FunctionUtils.openFunction(function, config);
            assertEquals(expectedOrder, OPENED);
            function.flatMap(GenericRowData.of(1, 2, 3, 4, 5), collector);
            assertEquals(1, outputs.size());
            assertEquals(27, outputs.get(0).getInt(0));
            assertEquals(105, outputs.get(0).getInt(1));
            assertEquals(expectedOrder, CALLED);

            function.flatMap(GenericRowData.of(2, 3, 4, 5, 6), collector);
            assertEquals(2, outputs.size());
            assertEquals(52, outputs.get(1).getInt(0));
            assertEquals(106, outputs.get(1).getInt(1));
            List<String> bothRows = new ArrayList<>(expectedOrder);
            bothRows.addAll(expectedOrder);
            assertEquals(bothRows, CALLED);
        } finally {
            FunctionUtils.closeFunction(function);
        }
        assertEquals(expectedOrder, CLOSED);
    }

    private static RexNode udfCall(String name, ScalarFunction function, RexNode... operands) {
        ScalarSqlFunction sqlFunction =
                new ScalarSqlFunction(FunctionIdentifier.of(name), name, function, TYPE_FACTORY, Option.empty());
        return REX_BUILDER.makeCall(INT_TYPE, sqlFunction, Arrays.asList(operands));
    }

    /** Public classes are required because generated code references the concrete UDF types. */
    public abstract static class TracedUdf extends ScalarFunction {
        private boolean opened;

        @Override
        public void open(FunctionContext context) {
            assertFalse(opened);
            assertEquals(UdfGroupCodegenTest.class.getClassLoader(), context.getUserCodeClassLoader());
            opened = true;
            OPENED.add(getClass().getSimpleName());
        }

        protected void recordCall() {
            assertTrue(opened, "UDF eval must run after open");
            CALLED.add(getClass().getSimpleName());
        }

        @Override
        public void close() {
            assertTrue(opened);
            opened = false;
            CLOSED.add(getClass().getSimpleName());
        }
    }

    public static class Udf1 extends TracedUdf {
        public int eval(int value) {
            recordCall();
            return value + 1;
        }
    }

    public static class Udf2 extends TracedUdf {
        public int eval(int value) {
            recordCall();
            return value * 2;
        }
    }

    public static class Udf3 extends TracedUdf {
        public int eval(int first, int second, int third) {
            recordCall();
            return first + second + third;
        }
    }

    public static class Udf4 extends TracedUdf {
        public int eval(int value) {
            recordCall();
            return value - 1;
        }
    }

    public static class Udf5 extends TracedUdf {
        public int eval(int first, int second) {
            recordCall();
            return first * second;
        }
    }

    public static class Udf6 extends TracedUdf {
        public int eval(int value) {
            recordCall();
            return value + 100;
        }
    }
}
