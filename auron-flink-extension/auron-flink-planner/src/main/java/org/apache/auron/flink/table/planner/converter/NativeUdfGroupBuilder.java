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

import com.google.protobuf.ByteString;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.apache.auron.flink.table.function.udtf.FlinkUdfGroupPayload;
import org.apache.auron.flink.utils.SchemaConverters;
import org.apache.auron.jni.AuronAdaptor;
import org.apache.auron.protobuf.FFIReaderExecNode;
import org.apache.auron.protobuf.FilterExecNode;
import org.apache.auron.protobuf.GenerateExecNode;
import org.apache.auron.protobuf.GenerateFunction;
import org.apache.auron.protobuf.GenerateUdtf;
import org.apache.auron.protobuf.Generator;
import org.apache.auron.protobuf.PhysicalExprNode;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.auron.protobuf.ProjectionExecNode;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.codegen.CodeGenUtils$;
import org.apache.flink.table.planner.codegen.CodeGeneratorContext;
import org.apache.flink.table.planner.codegen.ExprCodeGenerator;
import org.apache.flink.table.planner.codegen.FunctionCodeGenerator$;
import org.apache.flink.table.planner.codegen.GenerateUtils$;
import org.apache.flink.table.planner.codegen.GeneratedExpression;
import org.apache.flink.table.planner.functions.bridging.BridgingSqlFunction;
import org.apache.flink.table.planner.functions.utils.ScalarSqlFunction;
import org.apache.flink.table.planner.utils.JavaScalaConversionUtil;
import org.apache.flink.table.runtime.generated.GeneratedFunction;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;

/** Conservative first rollout: one group owns every UDF in a Calc's direct projections. */
final class NativeUdfGroupBuilder {
    private static final Logger LOG = LoggerFactory.getLogger(NativeUdfGroupBuilder.class);
    private static final Set<Class<?>> IMMUTABLE_PARAMETERS = new HashSet<>(Arrays.asList(
            boolean.class,
            byte.class,
            short.class,
            int.class,
            long.class,
            float.class,
            double.class,
            char.class,
            Boolean.class,
            Byte.class,
            Short.class,
            Integer.class,
            Long.class,
            Float.class,
            Double.class,
            Character.class,
            String.class));

    private NativeUdfGroupBuilder() {}

    static Optional<PhysicalPlanNode> tryBuild(
            ReadableConfig config, List<RexNode> projection, RexNode condition, RowType inputType, RowType outputType) {
        try {
            if (new HashSet<>(inputType.getFieldNames()).size() != inputType.getFieldCount()) {
                return Optional.empty(); // Native Generate binds passthrough columns by name.
            }
            if (condition != null) {
                condition.accept(new RexVisitorImpl<Void>(true) {
                    @Override
                    public Void visitCall(RexCall call) {
                        if (FlinkUdfCallConverter.isSupported(call)) {
                            throw new UnsupportedOperationException("UDF in condition splits instance ownership");
                        }
                        return super.visitCall(call);
                    }
                });
            }
            List<Integer> outputPositions = new ArrayList<>();
            List<Integer> passthroughInputs = new ArrayList<>();
            List<RexNode> groupProjection = new ArrayList<>();
            Map<Integer, RexInputRef> boundaryInputs = new LinkedHashMap<>();
            int[] callCount = {0};
            boolean[] borrowStrings = {true};
            RexShuttle rebind = new RexShuttle() {
                @Override
                public RexNode visitCall(RexCall call) {
                    if (!FlinkUdfCallConverter.isSupported(call)) {
                        throw new UnsupportedOperationException("Ordinary expression inside UDF group");
                    }
                    ScalarFunction function = call.getOperator() instanceof ScalarSqlFunction
                            ? ((ScalarSqlFunction) call.getOperator()).scalarFunction()
                            : (ScalarFunction) ((BridgingSqlFunction) call.getOperator()).getDefinition();
                    // Conservatively retain copying for the entire group if any eval overload
                    // accepts an internal, mutable or unknown parameter (including varargs).
                    borrowStrings[0] &= Arrays.stream(function.getClass().getMethods())
                            .filter(method -> method.getName().equals("eval"))
                            .flatMap(method -> Arrays.stream(method.getParameterTypes()))
                            .allMatch(IMMUTABLE_PARAMETERS::contains);
                    for (RexNode operand : call.getOperands()) {
                        if (!(operand instanceof RexInputRef) && !(operand instanceof RexCall)) {
                            throw new UnsupportedOperationException("Only column boundaries are enabled initially");
                        }
                    }
                    callCount[0]++;
                    return super.visitCall(call);
                }

                @Override
                public RexNode visitInputRef(RexInputRef ref) {
                    boundaryInputs.putIfAbsent(ref.getIndex(), ref);
                    int ordinal = new ArrayList<>(boundaryInputs.keySet()).indexOf(ref.getIndex());
                    return new RexInputRef(ordinal, ref.getType());
                }
            };
            for (int i = 0; i < projection.size(); i++) {
                RexNode expression = projection.get(i);
                if (expression instanceof RexCall && FlinkUdfCallConverter.isSupported((RexCall) expression)) {
                    outputPositions.add(i);
                    groupProjection.add(expression.accept(rebind));
                } else if (!(expression instanceof RexInputRef) && !(expression instanceof RexLiteral)) {
                    // Do not move UDFs across ordinary/short-circuit projection expressions.
                    return Optional.empty();
                } else if (expression instanceof RexInputRef) {
                    int index = ((RexInputRef) expression).getIndex();
                    if (!passthroughInputs.contains(index)) {
                        passthroughInputs.add(index);
                    }
                }
            }
            if (callCount[0] < 2) {
                return Optional.empty();
            }
            List<RowType.RowField> params = new ArrayList<>();
            for (RexInputRef ref : boundaryInputs.values()) {
                params.add(new RowType.RowField("p" + params.size(), inputType.getTypeAt(ref.getIndex())));
            }
            RowType groupInputType = new RowType(params);
            List<RowType.RowField> groupFields = new ArrayList<>();
            String prefix = "__auron_group_" + UUID.randomUUID().toString().replace("-", "") + "_";
            for (int position : outputPositions) {
                groupFields.add(new RowType.RowField(prefix + groupFields.size(), outputType.getTypeAt(position)));
            }
            RowType groupOutputType = new RowType(groupFields);
            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            CodeGeneratorContext codegenContext = new CodeGeneratorContext(config, classLoader);
            String inputTerm = CodeGenUtils$.MODULE$.DEFAULT_INPUT1_TERM();
            String collectorTerm = CodeGenUtils$.MODULE$.DEFAULT_COLLECTOR_TERM();
            ExprCodeGenerator expressions = new ExprCodeGenerator(codegenContext, false) {
                @Override
                public GeneratedExpression visitInputRef(RexInputRef ref) {
                    LogicalTypeRoot type =
                            groupInputType.getTypeAt(ref.getIndex()).getTypeRoot();
                    if (borrowStrings[0] && (type == LogicalTypeRoot.CHAR || type == LogicalTypeRoot.VARCHAR)) {
                        // Auron's reader creates an owned String per value. The generated function
                        // consumes it synchronously and the UDF only receives immutable Java values.
                        return GenerateUtils$.MODULE$.generateInputAccess(
                                codegenContext, groupInputType, inputTerm, ref.getIndex(), false, false);
                    }
                    return super.visitInputRef(ref);
                }
            };
            expressions.bindInput(groupInputType, inputTerm, Option.empty());
            List<GeneratedExpression> results = new ArrayList<>();
            for (RexNode expression : groupProjection) {
                results.add(expressions.generateExpression(expression));
            }
            GeneratedExpression result = expressions.generateResultExpression(
                    JavaScalaConversionUtil.toScala(results),
                    groupOutputType,
                    GenericRowData.class,
                    expressions.generateResultExpression$default$4(),
                    expressions.generateResultExpression$default$5(),
                    expressions.generateResultExpression$default$6(),
                    expressions.generateResultExpression$default$7());
            @SuppressWarnings("unchecked")
            Class<FlatMapFunction<RowData, RowData>> functionClass =
                    (Class<FlatMapFunction<RowData, RowData>>) (Class<?>) FlatMapFunction.class;
            GeneratedFunction<FlatMapFunction<RowData, RowData>> generated =
                    FunctionCodeGenerator$.MODULE$.generateFunction(
                            codegenContext,
                            "AuronUdfGroup",
                            functionClass,
                            // FunctionCodeGenerator inserts the reusable input unboxing itself.
                            result.code() + "\n" + collectorTerm + ".collect(" + result.resultTerm() + ");",
                            groupOutputType,
                            groupInputType,
                            inputTerm,
                            Option.empty(),
                            Option.empty(),
                            collectorTerm,
                            FunctionCodeGenerator$.MODULE$.generateFunction$default$11());
            FlinkUdfGroupPayload payload =
                    new FlinkUdfGroupPayload("calc:" + UUID.randomUUID(), generated, groupInputType, groupOutputType);
            ConverterContext inputContext = new ConverterContext(
                    config, AuronAdaptor.getInstance().getAuronConfiguration(), classLoader, inputType);
            FlinkNodeConverterFactory converters = FlinkNodeConverterFactory.getInstance();
            PhysicalPlanNode current = PhysicalPlanNode.newBuilder()
                    .setFfiReader(FFIReaderExecNode.newBuilder()
                            .setNumPartitions(1)
                            .setSchema(SchemaConverters.convertToAuronSchema(inputType, false))
                            .setExportIterProviderResourceId("placeholder"))
                    .build();
            if (condition != null) {
                Optional<PhysicalExprNode> filter = converters.convertRexNode(condition, inputContext);
                if (!filter.isPresent()) {
                    return Optional.empty();
                }
                current = PhysicalPlanNode.newBuilder()
                        .setFilter(FilterExecNode.newBuilder().setInput(current).addExpr(filter.get()))
                        .build();
            }
            Generator.Builder generator = Generator.newBuilder()
                    .setFunc(GenerateFunction.Udtf)
                    .setUdtf(GenerateUdtf.newBuilder()
                            .setSerialized(ByteString.copyFrom(payload.encode()))
                            .setReturnSchema(SchemaConverters.convertToAuronSchema(groupOutputType, false)));
            for (RexInputRef input : boundaryInputs.values()) {
                Optional<PhysicalExprNode> converted = converters.convertRexNode(input, inputContext);
                if (!converted.isPresent()) {
                    return Optional.empty();
                }
                generator.addChild(converted.get());
            }
            List<String> passthroughNames = new ArrayList<>();
            List<RowType.RowField> expandedFields = new ArrayList<>();
            for (int index : passthroughInputs) {
                passthroughNames.add(inputType.getFieldNames().get(index));
                expandedFields.add(inputType.getFields().get(index));
            }
            current = PhysicalPlanNode.newBuilder()
                    .setGenerate(GenerateExecNode.newBuilder()
                            .setInput(current)
                            .setGenerator(generator)
                            .setOuter(false)
                            .addAllRequiredChildOutput(passthroughNames)
                            .addAllGeneratorOutput(SchemaConverters.convertToAuronSchema(groupOutputType, false)
                                    .getColumnsList()))
                    .build();
            expandedFields.addAll(groupFields);
            ConverterContext outputContext = new ConverterContext(
                    config,
                    AuronAdaptor.getInstance().getAuronConfiguration(),
                    classLoader,
                    new RowType(expandedFields));
            ProjectionExecNode.Builder project = ProjectionExecNode.newBuilder().setInput(current);
            for (int i = 0; i < projection.size(); i++) {
                int groupOrdinal = outputPositions.indexOf(i);
                RexNode expression = groupOrdinal < 0
                        ? projection.get(i)
                        : new RexInputRef(
                                passthroughInputs.size() + groupOrdinal,
                                projection.get(i).getType());
                if (groupOrdinal < 0 && expression instanceof RexInputRef) {
                    expression = new RexInputRef(
                            passthroughInputs.indexOf(((RexInputRef) expression).getIndex()), expression.getType());
                }
                Optional<PhysicalExprNode> converted = converters.convertRexNode(expression, outputContext);
                if (!converted.isPresent()) {
                    return Optional.empty();
                }
                project.addExpr(converted.get())
                        .addExprName(outputType.getFieldNames().get(i))
                        .addDataType(SchemaConverters.convertToAuronArrowType(outputType.getTypeAt(i)));
            }
            return Optional.of(
                    PhysicalPlanNode.newBuilder().setProjection(project).build());
        } catch (Exception | LinkageError failure) {
            LOG.debug("UDF group not eligible; retaining scalar conversion", failure);
            return Optional.empty();
        }
    }
}
