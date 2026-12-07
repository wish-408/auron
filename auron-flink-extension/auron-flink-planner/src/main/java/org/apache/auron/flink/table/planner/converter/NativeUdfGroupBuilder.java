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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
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
import org.apache.calcite.sql.SqlKind;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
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

/** Dependency-based local UDF grouping; ordinary computations stay native. */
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
                return Optional.empty();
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
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            Plan plan = identify(projection, inputType, loader);
            if (plan.stages.stream().noneMatch(stage -> stage.group && stage.members.size() > 1)) {
                return Optional.empty();
            }
            // Separate generated functions cannot share a UDF instance with each other or scalar contexts.
            // Preserve the existing single-group path for volatile UDFs; do not reschedule them across native work.
            Map<String, Integer> functionOwners = new LinkedHashMap<>();
            boolean volatileUdf = false;
            for (int i = 0; i < plan.nodes.size(); i++) {
                if (plan.nodes.get(i).udf) {
                    ScalarFunction function = function((RexCall) plan.nodes.get(i).expression);
                    Integer owner = functionOwners.putIfAbsent(function.functionIdentifier(), plan.owners[i]);
                    if (owner != null && owner != plan.owners[i]) {
                        return Optional.empty();
                    }
                    volatileUdf |= !function.isDeterministic();
                }
            }
            if (volatileUdf) {
                if (plan.stages.size() != 1) {
                    return Optional.empty();
                }
                for (RexNode expression : projection) {
                    if (!(expression instanceof RexInputRef)
                            && !(expression instanceof RexLiteral)
                            && !(expression instanceof RexCall
                                    && FlinkUdfCallConverter.isSupported((RexCall) expression))) {
                        return Optional.empty();
                    }
                }
            }
            List<Set<Integer>> liveAfter = new ArrayList<>(Collections.nCopies(plan.stages.size(), null));
            Set<Integer> live = new LinkedHashSet<>();
            for (int root : plan.roots) {
                if (!(plan.nodes.get(root).expression instanceof RexLiteral)) {
                    live.add(root);
                }
            }
            for (int i = plan.stages.size() - 1; i >= 0; i--) {
                Stage stage = plan.stages.get(i);
                liveAfter.set(i, new LinkedHashSet<>(live));
                live.removeAll(stage.members);
                live.addAll(stage.inputs);
            }
            String prefix = "__auron_group_" + UUID.randomUUID().toString().replace("-", "") + "_";
            String scope = "calc:" + UUID.randomUUID();
            FlinkNodeConverterFactory converters = FlinkNodeConverterFactory.getInstance();
            ConverterContext inputContext = new ConverterContext(
                    config, AuronAdaptor.getInstance().getAuronConfiguration(), loader, inputType, scope);
            PhysicalPlanNode current = PhysicalPlanNode.newBuilder()
                    .setFfiReader(FFIReaderExecNode.newBuilder()
                            .setNumPartitions(1)
                            .setSchema(SchemaConverters.convertToAuronSchema(inputType, false))
                            .setExportIterProviderResourceId("placeholder"))
                    .build();
            if (condition != null) {
                PhysicalExprNode filter = converters
                        .convertRexNode(condition, inputContext)
                        .orElseThrow(() -> new UnsupportedOperationException("Unsupported native filter"));
                current = PhysicalPlanNode.newBuilder()
                        .setFilter(FilterExecNode.newBuilder().setInput(current).addExpr(filter))
                        .build();
            }
            List<Integer> currentSlots = new ArrayList<>();
            for (int i = 0; i < inputType.getFieldCount(); i++) {
                currentSlots.add(i);
            }
            for (int i = 0; i < plan.stages.size(); i++) {
                Stage stage = plan.stages.get(i);
                RowType currentType = rowType(plan, currentSlots, inputType, prefix);
                ConverterContext context = new ConverterContext(
                        config, AuronAdaptor.getInstance().getAuronConfiguration(), loader, currentType, scope);
                List<Integer> passthrough = new ArrayList<>();
                for (int slot : currentSlots) {
                    if (liveAfter.get(i).contains(slot)) {
                        passthrough.add(slot);
                    }
                }
                List<Integer> outputs = new ArrayList<>();
                for (int member : stage.members) {
                    if (liveAfter.get(i).contains(member)) {
                        outputs.add(member);
                    }
                }
                List<Integer> outputSlots = new ArrayList<>(passthrough);
                outputSlots.addAll(outputs);
                final List<Integer> stageSlots = currentSlots;
                if (stage.group && stage.members.size() > 1) {
                    List<RowType.RowField> parameters = new ArrayList<>();
                    for (int input : stage.inputs) {
                        parameters.add(new RowType.RowField(
                                "p" + parameters.size(),
                                FlinkTypeFactory.toLogicalType(
                                        plan.nodes.get(input).expression.getType())));
                    }
                    RowType groupInput = new RowType(parameters);
                    RowType groupOutput = rowType(plan, outputs, inputType, prefix);
                    FlinkUdfGroupPayload payload =
                            generate(config, loader, scope, plan, stage, groupInput, groupOutput);
                    Generator.Builder generator = Generator.newBuilder()
                            .setFunc(GenerateFunction.Udtf)
                            .setUdtf(GenerateUdtf.newBuilder()
                                    .setSerialized(ByteString.copyFrom(payload.encode()))
                                    .setReturnSchema(SchemaConverters.convertToAuronSchema(groupOutput, false)));
                    for (int input : stage.inputs) {
                        int ordinal = currentSlots.indexOf(input);
                        if (ordinal < 0) {
                            throw new IllegalStateException("Missing group boundary " + input);
                        }
                        generator.addChild(converters
                                .convertRexNode(
                                        new RexInputRef(
                                                ordinal,
                                                plan.nodes.get(input).expression.getType()),
                                        context)
                                .orElseThrow(() -> new UnsupportedOperationException("Unsupported group parameter")));
                    }
                    List<String> names = new ArrayList<>();
                    for (int input : passthrough) {
                        names.add(currentType.getFieldNames().get(currentSlots.indexOf(input)));
                    }
                    current = PhysicalPlanNode.newBuilder()
                            .setGenerate(GenerateExecNode.newBuilder()
                                    .setInput(current)
                                    .setGenerator(generator)
                                    .setOuter(false)
                                    .addAllRequiredChildOutput(names)
                                    .addAllGeneratorOutput(SchemaConverters.convertToAuronSchema(groupOutput, false)
                                            .getColumnsList()))
                            .build();
                } else {
                    ProjectionExecNode.Builder project =
                            ProjectionExecNode.newBuilder().setInput(current);
                    for (int slot : passthrough) {
                        int ordinal = currentSlots.indexOf(slot);
                        project.addExpr(converters
                                .convertRexNode(
                                        new RexInputRef(
                                                ordinal,
                                                plan.nodes.get(slot).expression.getType()),
                                        context)
                                .get());
                    }
                    for (int output : outputs) {
                        RexNode expression = stage.expressions
                                .get(stage.outputs.indexOf(output))
                                .accept(new RexShuttle() {
                                    @Override
                                    public RexNode visitInputRef(RexInputRef ref) {
                                        int slot = stage.inputs.get(ref.getIndex());
                                        int ordinal = stageSlots.indexOf(slot);
                                        if (ordinal < 0) {
                                            throw new IllegalStateException("Missing native boundary " + slot);
                                        }
                                        return new RexInputRef(ordinal, ref.getType());
                                    }
                                });
                        project.addExpr(converters
                                .convertRexNode(expression, context)
                                .orElseThrow(() -> new UnsupportedOperationException("Unsupported native expression")));
                    }
                    RowType outputRow = rowType(plan, outputSlots, inputType, prefix);
                    for (int field = 0; field < outputRow.getFieldCount(); field++) {
                        project.addExprName(outputRow.getFieldNames().get(field))
                                .addDataType(SchemaConverters.convertToAuronArrowType(outputRow.getTypeAt(field)));
                    }
                    current =
                            PhysicalPlanNode.newBuilder().setProjection(project).build();
                }
                currentSlots = outputSlots;
            }
            ConverterContext finalContext = new ConverterContext(
                    config,
                    AuronAdaptor.getInstance().getAuronConfiguration(),
                    loader,
                    rowType(plan, currentSlots, inputType, prefix),
                    scope);
            ProjectionExecNode.Builder project = ProjectionExecNode.newBuilder().setInput(current);
            for (int i = 0; i < plan.roots.length; i++) {
                int root = plan.roots[i];
                RexNode expression = plan.nodes.get(root).expression;
                if (!(expression instanceof RexLiteral)) {
                    int ordinal = currentSlots.indexOf(root);
                    if (ordinal < 0) {
                        throw new IllegalStateException("Missing final output " + root);
                    }
                    expression = new RexInputRef(ordinal, expression.getType());
                }
                project.addExpr(converters
                                .convertRexNode(expression, finalContext)
                                .get())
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

    private static ScalarFunction function(RexCall call) {
        return call.getOperator() instanceof ScalarSqlFunction
                ? ((ScalarSqlFunction) call.getOperator()).scalarFunction()
                : (ScalarFunction) ((BridgingSqlFunction) call.getOperator()).getDefinition();
    }

    private static RowType rowType(Plan plan, List<Integer> slots, RowType inputType, String prefix) {
        List<RowType.RowField> fields = new ArrayList<>();
        for (int slot : slots) {
            fields.add(
                    slot < inputType.getFieldCount()
                            ? inputType.getFields().get(slot)
                            : new RowType.RowField(
                                    prefix + slot,
                                    FlinkTypeFactory.toLogicalType(
                                            plan.nodes.get(slot).expression.getType())));
        }
        return new RowType(fields);
    }

    private static FlinkUdfGroupPayload generate(
            ReadableConfig config,
            ClassLoader loader,
            String scope,
            Plan plan,
            Stage stage,
            RowType groupInputType,
            RowType groupOutputType) {
        boolean borrowStrings = true;
        for (int member : stage.members) {
            ScalarFunction function = function((RexCall) plan.nodes.get(member).expression);
            borrowStrings &= Arrays.stream(function.getClass().getMethods())
                            .anyMatch(method -> method.getName().equals("eval"))
                    && Arrays.stream(function.getClass().getMethods())
                            .filter(method -> method.getName().equals("eval"))
                            .flatMap(method -> Arrays.stream(method.getParameterTypes()))
                            .allMatch(IMMUTABLE_PARAMETERS::contains);
        }
        final boolean borrow = borrowStrings;
        CodeGeneratorContext codegenContext = new CodeGeneratorContext(config, loader);
        String inputTerm = CodeGenUtils$.MODULE$.DEFAULT_INPUT1_TERM();
        String collectorTerm = CodeGenUtils$.MODULE$.DEFAULT_COLLECTOR_TERM();
        Map<RexCall, GeneratedExpression> evaluated = new IdentityHashMap<>();
        ExprCodeGenerator expressions = new ExprCodeGenerator(codegenContext, false) {
            @Override
            public GeneratedExpression visitInputRef(RexInputRef ref) {
                LogicalTypeRoot type = groupInputType.getTypeAt(ref.getIndex()).getTypeRoot();
                if (borrow && (type == LogicalTypeRoot.CHAR || type == LogicalTypeRoot.VARCHAR)) {
                    return GenerateUtils$.MODULE$.generateInputAccess(
                            codegenContext, groupInputType, inputTerm, ref.getIndex(), false, false);
                }
                return super.visitInputRef(ref);
            }

            @Override
            public GeneratedExpression visitCall(RexCall call) {
                GeneratedExpression cached = evaluated.get(call);
                return cached == null ? super.visitCall(call) : cached;
            }
        };
        expressions.bindInput(groupInputType, inputTerm, Option.empty());
        Map<Integer, RexNode> rebound = new LinkedHashMap<>();
        for (int i = 0; i < stage.inputs.size(); i++) {
            int slot = stage.inputs.get(i);
            rebound.put(slot, new RexInputRef(i, plan.nodes.get(slot).expression.getType()));
        }
        for (int i = 0; i < plan.nodes.size(); i++) {
            if (plan.nodes.get(i).expression instanceof RexLiteral) {
                rebound.put(i, plan.nodes.get(i).expression);
            }
        }
        StringBuilder body = new StringBuilder();
        Map<Integer, GeneratedExpression> values = new LinkedHashMap<>();
        for (int member : stage.members) {
            Node node = plan.nodes.get(member);
            List<RexNode> arguments = new ArrayList<>();
            for (int argument : node.arguments) {
                arguments.add(rebound.get(argument));
            }
            RexCall call = ((RexCall) node.expression).clone(node.expression.getType(), arguments);
            GeneratedExpression value = expressions.generateExpression(call);
            body.append(value.code()).append('\n');
            GeneratedExpression reference = new GeneratedExpression(
                    value.resultTerm(), value.nullTerm(), "", value.resultType(), value.literalValue());
            evaluated.put(call, reference);
            values.put(member, reference);
            rebound.put(member, call);
        }
        List<GeneratedExpression> results = new ArrayList<>();
        for (int output : stage.outputs) {
            results.add(values.get(output));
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
                        body + result.code() + "\n" + collectorTerm + ".collect(" + result.resultTerm() + ");",
                        groupOutputType,
                        groupInputType,
                        inputTerm,
                        Option.empty(),
                        Option.empty(),
                        collectorTerm,
                        FunctionCodeGenerator$.MODULE$.generateFunction$default$11());
        return new FlinkUdfGroupPayload(scope, generated, groupInputType, groupOutputType);
    }

    static final class Node {
        final RexNode expression;
        final int[] arguments;
        final boolean udf;

        Node(RexNode expression, int[] arguments) {
            this.expression = expression;
            this.arguments = arguments;
            this.udf = expression instanceof RexCall && FlinkUdfCallConverter.isSupported((RexCall) expression);
        }
    }

    static final class Stage {
        final boolean group;
        final List<Integer> members;
        final List<Integer> inputs;
        final List<Integer> outputs;
        // Compact boundary ordinals, no ordinary computation inside group expressions.
        // Explicitly shared UDF nodes also remain shared in the rebound expressions.
        final List<RexNode> expressions;

        Stage(
                boolean group,
                List<Integer> members,
                List<Integer> inputs,
                List<Integer> outputs,
                List<RexNode> expressions) {
            this.group = group;
            this.members = members;
            this.inputs = inputs;
            this.outputs = outputs;
            this.expressions = expressions;
        }
    }

    static final class Plan {
        final List<Node> nodes;
        final int[] owners;
        final List<Stage> stages;
        final int[] roots;

        Plan(List<Node> nodes, int[] owners, List<Stage> stages, int[] roots) {
            this.nodes = nodes;
            this.owners = owners;
            this.stages = stages;
            this.roots = roots;
        }
    }

    static Plan identify(List<RexNode> projection, RowType inputType, ClassLoader classLoader) {
        // Explicit stack avoids deep RexVisitor recursion and RexNode structural hashing.
        // Only input columns are deduplicated by ordinal; UDF identity is never deduplicated.
        Map<RexNode, Integer> ids = new IdentityHashMap<>();
        Map<Integer, Integer> columns = new LinkedHashMap<>();
        List<Node> nodes = new ArrayList<>();
        FlinkTypeFactory types = new FlinkTypeFactory(classLoader, FlinkTypeSystem.INSTANCE);
        for (int i = 0; i < inputType.getFieldCount(); i++) {
            nodes.add(new Node(
                    new RexInputRef(i, types.createFieldTypeFromLogicalType(inputType.getTypeAt(i))), new int[0]));
            columns.put(i, i);
        }
        int[] roots = new int[projection.size()];
        for (int i = 0; i < projection.size(); i++) {
            Deque<RexNode> stack = new ArrayDeque<>();
            stack.push(projection.get(i));
            while (!stack.isEmpty()) {
                RexNode expression = stack.peek();
                if (ids.containsKey(expression)) {
                    stack.pop();
                    continue;
                }
                if (expression instanceof RexInputRef) {
                    int column = ((RexInputRef) expression).getIndex();
                    if (columns.containsKey(column)) {
                        if (!nodes.get(columns.get(column)).expression.getType().equals(expression.getType())) {
                            throw new IllegalArgumentException("Conflicting types for input column " + column);
                        }
                        ids.put(expression, columns.get(column));
                        stack.pop();
                        continue;
                    }
                }
                List<RexNode> arguments = Collections.emptyList();
                if (expression instanceof RexCall) {
                    RexCall call = (RexCall) expression;
                    if (!FlinkUdfCallConverter.isSupported(call)
                            && (call.getKind() == SqlKind.CASE
                                    || call.getKind() == SqlKind.AND
                                    || call.getKind() == SqlKind.OR
                                    || call.getKind() == SqlKind.COALESCE
                                    || call.getKind() == SqlKind.NULLIF
                                    || !call.getOperator().isDeterministic()
                                    || call.getOperator().getName().equalsIgnoreCase("IF"))) {
                        throw new UnsupportedOperationException("Conditional or volatile ordinary computation");
                    }
                    arguments = call.getOperands();
                } else if (!(expression instanceof RexInputRef) && !(expression instanceof RexLiteral)) {
                    throw new IllegalArgumentException("Unsupported Rex node");
                }
                boolean ready = true;
                for (int j = arguments.size() - 1; j >= 0; j--) {
                    if (!ids.containsKey(arguments.get(j))) {
                        stack.push(arguments.get(j));
                        ready = false;
                    }
                }
                if (!ready) {
                    continue;
                }
                int[] dependencies = new int[arguments.size()];
                for (int j = 0; j < dependencies.length; j++) {
                    dependencies[j] = ids.get(arguments.get(j));
                }
                int id = nodes.size();
                nodes.add(new Node(expression, dependencies));
                ids.put(expression, id);
                if (expression instanceof RexInputRef) {
                    columns.put(((RexInputRef) expression).getIndex(), id);
                }
                stack.pop();
            }
            roots[i] = ids.get(projection.get(i));
        }

        int[] owners = new int[nodes.size()];
        for (int i = 0; i < owners.length; i++) {
            owners[i] = i;
        }
        // Preserve direct UDF dependencies before coalescing independent regions.
        for (int i = 0; i < nodes.size(); i++) {
            if (nodes.get(i).udf) {
                for (int argument : nodes.get(i).arguments) {
                    if (nodes.get(argument).udf) {
                        merge(nodes, owners, owners[argument], owners[i]);
                    }
                }
            }
        }
        boolean changed;
        do {
            changed = false;
            List<Integer> groups = new ArrayList<>();
            for (int i = 0; i < nodes.size(); i++) {
                if (nodes.get(i).udf && !groups.contains(owners[i])) {
                    groups.add(owners[i]);
                }
            }
            outer:
            for (int i = 0; i < groups.size(); i++) {
                for (int j = i + 1; j < groups.size(); j++) {
                    if (merge(nodes, owners, groups.get(i), groups.get(j))) {
                        changed = true;
                        break outer;
                    }
                }
            }
        } while (changed);

        // Consecutive native operations need only one projection, not one Arrow stage per operator.
        int previousNative = -1;
        for (int owner : order(nodes, owners)) {
            if (!(nodes.get(owner).expression instanceof RexCall)) {
                continue;
            }
            if (nodes.get(owner).udf) {
                previousNative = -1;
            } else if (previousNative < 0) {
                previousNative = owner;
            } else {
                for (int i = 0; i < owners.length; i++) {
                    if (owners[i] == owner) {
                        owners[i] = previousNative;
                    }
                }
            }
        }
        List<Stage> stages = new ArrayList<>();
        Set<Integer> required = new LinkedHashSet<>();
        for (int root : roots) {
            required.add(root);
        }
        for (int consumer = 0; consumer < nodes.size(); consumer++) {
            for (int argument : nodes.get(consumer).arguments) {
                if (owners[argument] != owners[consumer]) {
                    required.add(argument);
                }
            }
        }
        for (int owner : order(nodes, owners)) {
            Node first = nodes.get(owner);
            if (!(first.expression instanceof RexCall)) {
                continue;
            }
            List<Integer> members = new ArrayList<>();
            Set<Integer> boundaries = new LinkedHashSet<>();
            List<Integer> outputs = new ArrayList<>();
            for (int i = 0; i < nodes.size(); i++) {
                if (owners[i] == owner) {
                    members.add(i);
                    for (int argument : nodes.get(i).arguments) {
                        if (owners[argument] != owner && !(nodes.get(argument).expression instanceof RexLiteral)) {
                            boundaries.add(argument);
                        }
                    }
                    if (required.contains(i)) {
                        outputs.add(i);
                    }
                }
            }
            List<Integer> inputs = new ArrayList<>(boundaries);
            Map<Integer, RexNode> rebound = new LinkedHashMap<>();
            for (int i = 0; i < nodes.size(); i++) {
                if (nodes.get(i).expression instanceof RexLiteral) {
                    rebound.put(i, nodes.get(i).expression);
                }
            }
            for (int i = 0; i < inputs.size(); i++) {
                rebound.put(
                        inputs.get(i),
                        new RexInputRef(i, nodes.get(inputs.get(i)).expression.getType()));
            }
            for (int member : members) {
                Node node = nodes.get(member);
                List<RexNode> arguments = new ArrayList<>();
                for (int argument : node.arguments) {
                    arguments.add(rebound.get(argument));
                }
                rebound.put(member, ((RexCall) node.expression).clone(node.expression.getType(), arguments));
            }
            List<RexNode> expressions = new ArrayList<>();
            for (int output : outputs) {
                expressions.add(rebound.get(output));
            }
            stages.add(new Stage(first.udf, members, inputs, outputs, expressions));
        }
        return new Plan(nodes, owners, stages, roots);
    }

    private static boolean merge(List<Node> nodes, int[] owners, int left, int right) {
        if (left == right) {
            return false;
        }
        int[] candidate = owners.clone();
        int representative = Math.min(left, right);
        for (int i = 0; i < candidate.length; i++) {
            if (candidate[i] == left || candidate[i] == right) {
                candidate[i] = representative;
            }
        }
        if (order(nodes, candidate) == null) {
            return false;
        }
        System.arraycopy(candidate, 0, owners, 0, owners.length);
        return true;
    }

    // Topological order of the quotient graph; null means the contraction is unsafe.
    private static List<Integer> order(List<Node> nodes, int[] owners) {
        List<Set<Integer>> edges = new ArrayList<>();
        int[] indegree = new int[nodes.size()];
        Set<Integer> units = new LinkedHashSet<>();
        for (int i = 0; i < nodes.size(); i++) {
            edges.add(new LinkedHashSet<>());
            units.add(owners[i]);
        }
        for (int consumer = 0; consumer < nodes.size(); consumer++) {
            for (int argument : nodes.get(consumer).arguments) {
                int from = owners[argument];
                int to = owners[consumer];
                if (from != to && edges.get(from).add(to)) {
                    indegree[to]++;
                }
            }
        }
        PriorityQueue<Integer> ready = new PriorityQueue<>();
        for (int unit : units) {
            if (indegree[unit] == 0) {
                ready.add(unit);
            }
        }
        List<Integer> result = new ArrayList<>();
        while (!ready.isEmpty()) {
            int unit = ready.remove();
            result.add(unit);
            for (int target : edges.get(unit)) {
                if (--indegree[target] == 0) {
                    ready.add(target);
                }
            }
        }
        return result.size() == units.size() ? result : null;
    }
}
