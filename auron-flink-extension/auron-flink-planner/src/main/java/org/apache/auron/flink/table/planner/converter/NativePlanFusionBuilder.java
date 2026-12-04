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

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.auron.flink.table.planner.UnsupportedFlinkNodeRecorder;
import org.apache.auron.flink.utils.SchemaConverters;
import org.apache.auron.jni.AuronAdaptor;
import org.apache.auron.protobuf.FFIReaderExecNode;
import org.apache.auron.protobuf.FilterExecNode;
import org.apache.auron.protobuf.PhysicalExprNode;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.auron.protobuf.ProjectionExecNode;
import org.apache.calcite.rex.RexNode;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds a native {@code Project[Filter?[FFIReader-placeholder]]} {@link PhysicalPlanNode} from a
 * Calc's projection and condition.
 *
 * <p>This is the single source of truth for the planner-side Calc-to-native plan composition. Both
 * the shadowed {@code StreamExecCalc} (standalone native Calc) and the graph-level fusion processor
 * build the same sub-plan through {@link #buildNativeCalcPlan}; keeping it here avoids duplicating
 * the converter-framework walk and the {@code FFIReader} leaf assembly.
 * Safe projection UDF groups may add a {@code Generate} between Filter and Project; their Rex
 * analysis and codegen run before the original scalar conversion below.
 *
 * <p>UDF handling is caller-scoped through {@link UdfConversion}: the standalone native Calc path
 * converts user-defined function calls into wrapper nodes (the Calc operator owns their lifecycle),
 * while callers that have not staged a UDF lifecycle owner leave them unsupported so the Calc does
 * not run a plan whose UDF payloads nothing will bind.
 */
public final class NativePlanFusionBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(NativePlanFusionBuilder.class);

    /**
     * Whether a plan composition admits converting user-defined ScalarFunction calls to native UDF
     * wrapper nodes.
     *
     * <ul>
     *   <li>{@link #ENABLED} — UDF calls convert; each converted call's payload carries the
     *       composition's per-Calc scope and a registration order, so the runtime lifecycle can
     *       share or isolate function instances like the native codegen it replaces.
     *   <li>{@link #DISABLED} — UDF calls report unsupported, so the whole composition fails and
     *       the Calc runs through a path that owns the UDF lifecycle (for the fusion processor:
     *       unfused, as a standalone native Calc or Flink codegen).
     * </ul>
     */
    public enum UdfConversion {
        ENABLED,
        DISABLED
    }

    private NativePlanFusionBuilder() {
        // utility class
    }

    /**
     * Attempts to compose a native {@code Project[Filter?[FFIReader-placeholder]]} plan from the
     * given projection and condition with UDF conversion disabled; see
     * {@link #buildNativeCalcPlan(ReadableConfig, List, RexNode, RowType, RowType, UdfConversion)}.
     *
     * @param tableConfig the table-level configuration used to seed the converter context
     * @param projection the projection expressions evaluated per row
     * @param condition the filter expression evaluated per row, or {@code null} for no filter
     * @param inputRowType the upstream row type used by the converter context
     * @param outputRowType the row type of this Calc's output
     * @return a composed plan, or empty if conversion failed
     */
    public static Optional<PhysicalPlanNode> buildNativeCalcPlan(
            ReadableConfig tableConfig,
            List<RexNode> projection,
            @Nullable RexNode condition,
            RowType inputRowType,
            RowType outputRowType) {
        return buildNativeCalcPlan(
                tableConfig, projection, condition, inputRowType, outputRowType, UdfConversion.DISABLED);
    }

    /**
     * Attempts to compose a native {@code Project[Generate?[Filter?[FFIReader-placeholder]]]} plan
     * from the given projection and condition. Returns {@link Optional#empty()} if any {@link RexNode} is
     * unsupported by the converter framework, or if plan composition throws — both signals are the
     * same for the caller: the Calc cannot run natively.
     *
     * <p>The outer {@link Throwable} catch is defence-in-depth: the converter framework already
     * catches per-{@link RexNode} {@link Exception}, but {@link SchemaConverters} can throw {@link
     * UnsupportedOperationException} on a {@link RowType} containing an unsupported logical type, and
     * protobuf composition can theoretically throw on invalid inputs. Treating any failure as an
     * empty result keeps the caller safe.
     *
     * <p>With UDF conversion enabled, a safe group is identified before Rex conversion and compiled
     * with Flink Calc codegen. Its condition remains native below Generate, and its projection
     * consumers reference the generated output columns. If grouping is ineligible, scalar conversion
     * remains available; grouping failure alone does not require falling back to Flink execution.
     *
     * <p>On the scalar path, the converter context converts the condition first and then the projection columns in
     * order, and nested expressions in operand order — the same sequence in which the native Calc
     * codegen registers its function references — so UDF registration orders embedded in the plan
     * payloads reproduce native instance-sharing semantics.
     *
     * @param tableConfig the table-level configuration used to seed the converter context
     * @param projection the projection expressions evaluated per row
     * @param condition the filter expression evaluated per row, or {@code null} for no filter
     * @param inputRowType the upstream row type used by the converter context
     * @param outputRowType the row type of this Calc's output
     * @param udfConversion whether user-defined function calls convert to native wrapper nodes
     * @return a composed plan, or empty if conversion failed
     */
    public static Optional<PhysicalPlanNode> buildNativeCalcPlan(
            ReadableConfig tableConfig,
            List<RexNode> projection,
            @Nullable RexNode condition,
            RowType inputRowType,
            RowType outputRowType,
            UdfConversion udfConversion) {
        try {
            if (udfConversion == UdfConversion.ENABLED) {
                Optional<PhysicalPlanNode> grouped =
                        NativeUdfGroupBuilder.tryBuild(tableConfig, projection, condition, inputRowType, outputRowType);
                if (grouped.isPresent()) {
                    return grouped;
                }
            }
            final ConverterContext ctx = new ConverterContext(
                    tableConfig,
                    AuronAdaptor.getInstance().getAuronConfiguration(),
                    Thread.currentThread().getContextClassLoader(),
                    inputRowType,
                    udfConversion == UdfConversion.ENABLED ? newUdfScope() : null);
            final FlinkNodeConverterFactory converters = FlinkNodeConverterFactory.getInstance();

            PhysicalExprNode filterExpr = null;
            if (condition != null) {
                final Optional<PhysicalExprNode> c = converters.convertRexNode(condition, ctx);
                if (!c.isPresent()) {
                    recordFallback(condition.getClass());
                    return Optional.empty();
                }
                filterExpr = c.get();
            }

            final List<PhysicalExprNode> projectExprs = new ArrayList<>(projection.size());
            for (RexNode rex : projection) {
                final Optional<PhysicalExprNode> c = converters.convertRexNode(rex, ctx);
                if (!c.isPresent()) {
                    recordFallback(rex.getClass());
                    return Optional.empty();
                }
                projectExprs.add(c.get());
            }

            // numPartitions = 1 because each parallel FlinkAuronCalcOperator subtask owns a
            // single Java-side exporter and one corresponding native partition; per-subtask
            // parallelism is governed by Flink's outer Transformation parallelism, not by the
            // FFI Reader's partition count.
            final FFIReaderExecNode ffiReader = FFIReaderExecNode.newBuilder()
                    .setNumPartitions(1)
                    .setSchema(SchemaConverters.convertToAuronSchema(inputRowType, false))
                    .setExportIterProviderResourceId("placeholder")
                    .build();
            PhysicalPlanNode current =
                    PhysicalPlanNode.newBuilder().setFfiReader(ffiReader).build();

            if (filterExpr != null) {
                final FilterExecNode filterNode = FilterExecNode.newBuilder()
                        .setInput(current)
                        .addExpr(filterExpr)
                        .build();
                current = PhysicalPlanNode.newBuilder().setFilter(filterNode).build();
            }

            final ProjectionExecNode.Builder proj =
                    ProjectionExecNode.newBuilder().setInput(current);
            for (int i = 0; i < projectExprs.size(); i++) {
                proj.addExpr(projectExprs.get(i));
                proj.addExprName(outputRowType.getFieldNames().get(i));
                proj.addDataType(SchemaConverters.convertToAuronArrowType(outputRowType.getTypeAt(i)));
            }
            return Optional.of(
                    PhysicalPlanNode.newBuilder().setProjection(proj.build()).build());

        } catch (Throwable t) {
            UnsupportedFlinkNodeRecorder.recordCompositionFailure();
            LOG.warn(
                    "Auron native Calc plan composition threw {}; the Calc cannot run natively.",
                    t.getClass().getName(),
                    t);
            return Optional.empty();
        }
    }

    /**
     * Mints the per-Calc scope for one UDF-enabled composition. Each composition call serves one
     * original Calc, so a fresh unique scope guarantees functions of different Calcs never merge
     * into one shared instance; all parallel subtasks of the Calc operator share this scope through
     * the same serialized plan and stay isolated through their own per-subtask lifecycle.
     */
    private static String newUdfScope() {
        return "calc:" + UUID.randomUUID();
    }

    /**
     * Logs a WARN line on the first occurrence of each unsupported {@link RexNode} class per JVM.
     * Subsequent occurrences are silent.
     */
    private static void recordFallback(Class<? extends RexNode> unsupportedRexClass) {
        if (UnsupportedFlinkNodeRecorder.recordFallback(unsupportedRexClass)) {
            LOG.warn(
                    "Auron native Calc fallback: unsupported RexNode {}; the Calc cannot run natively.",
                    unsupportedRexClass.getName());
        }
    }
}
