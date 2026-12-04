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
package org.apache.auron.flink.table.function.udtf;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.auron.configuration.AuronConfiguration;
import org.apache.auron.flink.arrow.FlinkArrowReader;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.arrow.FlinkArrowWriter;
import org.apache.auron.functions.AuronUDTFWrapperContext;
import org.apache.auron.jni.AuronAdaptor;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.util.FunctionUtils;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Collector;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

/** Arrow transport for a generated, condition-free, one-row-per-input calculation. */
public final class MergedUDTFWrapperContext implements AuronUDTFWrapperContext, AutoCloseable {
    private final FlatMapFunction<RowData, RowData> function;
    private final RowType inputRowType;
    private final RowType outputRowType;
    private final Schema inputSchema;
    private final RowData.FieldGetter[] inputGetters;
    private final GenericRowData inputRow;
    private final RowType ffiOutputRowType;
    private final Schema ffiOutputSchema;
    private final DictionaryProvider dictionaryProvider = new DictionaryProvider.MapDictionaryProvider();
    private final int batchSize;
    private final int maxBatchMemorySize;
    private VectorSchemaRoot inputRoot;
    private FlinkArrowReader arrowReader;
    private int nextInputRow;
    private double inputBytesPerRow;
    private double[] lastVariableBytesPerRow;
    private volatile boolean stopped;
    private boolean closed;

    /** Takes ownership of the already opened function, including its close on failure. */
    public MergedUDTFWrapperContext(
            FlatMapFunction<RowData, RowData> function, RowType inputRowType, RowType outputRowType) {
        this.function = Preconditions.checkNotNull(function, "function");
        this.inputRowType = Preconditions.checkNotNull(inputRowType, "inputRowType");
        this.outputRowType = Preconditions.checkNotNull(outputRowType, "outputRowType");
        Preconditions.checkArgument(outputRowType.getFieldCount() > 0, "Empty group output");
        inputSchema = FlinkArrowUtils.toArrowSchema(inputRowType);
        inputGetters = new RowData.FieldGetter[inputRowType.getFieldCount()];
        inputRow = new GenericRowData(inputGetters.length);
        for (int i = 0; i < inputGetters.length; i++) {
            inputGetters[i] = RowData.createFieldGetter(inputRowType.getTypeAt(i), i);
        }
        ffiOutputRowType = RowType.of(
                new LogicalType[] {new IntType(false), outputRowType.copy(false)}, new String[] {"id", "element"});
        ffiOutputSchema = FlinkArrowUtils.toArrowSchema(ffiOutputRowType);
        AuronConfiguration config = AuronAdaptor.getInstance().getAuronConfiguration();
        batchSize = config.getInteger(AuronConfiguration.BATCH_SIZE);
        maxBatchMemorySize = config.getInteger(AuronConfiguration.SUGGESTED_BATCH_MEM_SIZE);
        Preconditions.checkArgument(batchSize > 0 && maxBatchMemorySize > 0, "Invalid output batch limits");
    }

    @Override
    public synchronized void evalStart(long inputPtr) {
        Preconditions.checkState(!stopped, "UDTF context is stopped or failed");
        Preconditions.checkState(
                inputRoot == null || nextInputRow == inputRoot.getRowCount(),
                "Previous input batch has not been consumed");
        try {
            if (inputRoot != null) {
                inputRoot.close();
                inputRoot = null;
            }
            arrowReader = null;
            inputRoot = VectorSchemaRoot.create(inputSchema, FlinkArrowUtils.getRootAllocator());
            try (ArrowArray array = ArrowArray.wrap(inputPtr)) {
                Data.importIntoVectorSchemaRoot(
                        FlinkArrowUtils.getRootAllocator(), array, inputRoot, dictionaryProvider);
            }
            arrowReader = FlinkArrowReader.create(inputRoot, inputRowType);
            nextInputRow = 0;
            inputBytesPerRow = inputRoot.getRowCount() == 0
                    ? 32.0
                    : Math.max(
                            32.0,
                            inputRoot.getFieldVectors().stream()
                                            .mapToLong(FieldVector::getBufferSize)
                                            .sum()
                                    / (double) inputRoot.getRowCount());
        } catch (Throwable failure) {
            throw fail(failure);
        }
    }

    @Override
    public synchronized int evalLoop(long outputPtr) {
        Preconditions.checkState(!stopped && arrowReader != null, "UDTF context has no active input or is stopped");
        try (BufferAllocator allocator =
                        FlinkArrowUtils.getRootAllocator().newChildAllocator("MergedUDTFOutput", 0, Long.MAX_VALUE);
                VectorSchemaRoot outputRoot = VectorSchemaRoot.create(ffiOutputSchema, allocator)) {
            OutputBatch batch = prepareOutputBatch(outputRoot);
            FlinkArrowWriter writer = batch.writer;
            // Consume generated rows immediately: codegen may reuse its output object.
            int[] collected = {0};
            GenericRowData ffiRow = new GenericRowData(2);
            Collector<RowData> collector = new Collector<RowData>() {

                @Override
                public void collect(RowData row) {
                    Preconditions.checkState(collected[0] == 0, "Generated group emitted more than one row");
                    Preconditions.checkArgument(
                            row != null && row.getArity() == outputRowType.getFieldCount(),
                            "Generated group output does not match its row type");
                    ffiRow.setField(0, nextInputRow);
                    ffiRow.setField(1, row);
                    writer.write(ffiRow);
                    collected[0]++;
                }

                @Override
                public void close() {}
            };
            int writtenRows = 0;
            while (nextInputRow < inputRoot.getRowCount()
                    && writtenRows < batch.targetRows
                    && (writtenRows == 0 || allocator.getAllocatedMemory() < maxBatchMemorySize)) {
                Preconditions.checkState(!stopped, "UDTF context is stopped");
                // Read each boundary field once; generated getters then access cached references.
                RowData arrowRow = arrowReader.read(nextInputRow);
                for (int i = 0; i < inputGetters.length; i++) {
                    inputRow.setField(i, inputGetters[i].getFieldOrNull(arrowRow));
                }
                function.flatMap(inputRow, collector);
                Preconditions.checkState(collected[0] == 1, "Generated group did not emit a row");
                collected[0] = 0;
                nextInputRow++;
                writtenRows++;
            }
            writer.finish();
            for (int i = 0; i < batch.variableVectors.size() && writtenRows > 0; i++) {
                lastVariableBytesPerRow[i] =
                        batch.variableVectors.get(i).getOffsetBuffer().getInt((long) writtenRows * 4)
                                / (double) writtenRows;
            }
            try (ArrowArray array = ArrowArray.wrap(outputPtr)) {
                Data.exportVectorSchemaRoot(FlinkArrowUtils.getRootAllocator(), outputRoot, dictionaryProvider, array);
            }
            return nextInputRow;
        } catch (Throwable failure) {
            throw fail(failure);
        }
    }

    /** Estimates a balanced output batch and preallocates its variable-width buffers. */
    private OutputBatch prepareOutputBatch(VectorSchemaRoot outputRoot) {
        // Descend through ROW/STRUCT, not ARRAY/MAP: their element count is not the row count.
        List<FieldVector> fields = new ArrayList<>(outputRoot.getFieldVectors());
        List<BaseVariableWidthVector> variableVectors = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++) {
            FieldVector vector = fields.get(i);
            if (vector instanceof StructVector) {
                fields.addAll(vector.getChildrenFromFields());
            } else if (vector instanceof BaseVariableWidthVector) {
                variableVectors.add((BaseVariableWidthVector) vector);
            }
        }
        if (lastVariableBytesPerRow == null) {
            lastVariableBytesPerRow = new double[variableVectors.size()];
            Arrays.fill(lastVariableBytesPerRow, -1.0);
        }
        double[] estimates = new double[variableVectors.size()];
        double bytesPerRow = 8.0 * fields.size();
        for (int i = 0; i < estimates.length; i++) {
            estimates[i] = Math.min(
                    // Share the input-size hint only during cold start. Once observed,
                    // each output column has its own estimate, including all-null columns.
                    Math.max(
                            8.0,
                            lastVariableBytesPerRow[i] < 0
                                    ? inputBytesPerRow / estimates.length
                                    : lastVariableBytesPerRow[i]),
                    Math.max(1.0, maxBatchMemorySize / (2.0 * estimates.length)));
            bytesPerRow += estimates[i];
        }
        int remaining = inputRoot.getRowCount() - nextInputRow;
        // Reserve headroom for Arrow's power-of-two allocations and offsets/null buffers.
        int rowsPerBatch = variableVectors.isEmpty()
                ? batchSize
                : Math.max(1, Math.min(batchSize, (int) ((maxBatchMemorySize / 2.0 - 65536) / bytesPerRow)));
        // Balance the remaining rows rather than leave a tiny tail for native coalesce.
        int outputBatchCount = remaining == 0 ? 1 : (remaining - 1) / rowsPerBatch + 1;
        int targetRows = (int) ((remaining + (long) outputBatchCount - 1) / outputBatchCount);
        FlinkArrowWriter writer = FlinkArrowWriter.create(outputRoot, ffiOutputRowType, targetRows, 0.0);
        for (int i = 0; i < variableVectors.size() && targetRows > 0; i++) {
            BaseVariableWidthVector vector = variableVectors.get(i);
            vector.setInitialCapacity(targetRows, estimates[i]);
            vector.allocateNew();
        }
        return new OutputBatch(writer, targetRows, variableVectors);
    }

    private static final class OutputBatch {
        private final FlinkArrowWriter writer;
        private final int targetRows;
        private final List<BaseVariableWidthVector> variableVectors;

        private OutputBatch(FlinkArrowWriter writer, int targetRows, List<BaseVariableWidthVector> variableVectors) {
            this.writer = writer;
            this.targetRows = targetRows;
            this.variableVectors = variableVectors;
        }
    }

    @Override
    public synchronized void terminateLoop(long outputPtr) {
        Preconditions.checkState(!stopped, "UDTF context is stopped or failed");
        Preconditions.checkState(
                inputRoot == null || nextInputRow == inputRoot.getRowCount(),
                "Cannot terminate an unconsumed input batch");
        try (VectorSchemaRoot root = VectorSchemaRoot.create(ffiOutputSchema, FlinkArrowUtils.getRootAllocator());
                ArrowArray array = ArrowArray.wrap(outputPtr)) {
            FlinkArrowWriter writer = FlinkArrowWriter.create(root, ffiOutputRowType, 0, 0.0);
            writer.finish();
            Data.exportVectorSchemaRoot(FlinkArrowUtils.getRootAllocator(), root, dictionaryProvider, array);
        } catch (Throwable failure) {
            throw fail(failure);
        }
    }

    /** Stop callbacks without waiting on a running user function; cleanup follows native shutdown. */
    public void stop() {
        stopped = true;
    }

    @Override
    public synchronized void close() throws Exception {
        stopped = true;
        if (closed) {
            return;
        }
        closed = true;
        arrowReader = null;
        for (int i = 0; i < inputGetters.length; i++) {
            inputRow.setField(i, null);
        }
        try {
            if (inputRoot != null) {
                inputRoot.close();
            }
        } finally {
            inputRoot = null;
            FunctionUtils.closeFunction(function);
        }
    }

    private RuntimeException fail(Throwable failure) {
        try {
            close();
        } catch (Throwable cleanupFailure) {
            if (cleanupFailure != failure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        return failure instanceof RuntimeException ? (RuntimeException) failure : new FlinkRuntimeException(failure);
    }
}
