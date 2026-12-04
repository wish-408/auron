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
package org.apache.auron.flink.table.function.udf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.auron.configuration.AuronConfiguration;
import org.apache.auron.flink.arrow.FlinkArrowReader;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.arrow.FlinkArrowWriter;
import org.apache.auron.flink.table.function.udtf.MergedUDTFWrapperContext;
import org.apache.auron.jni.AuronAdaptor;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class MergedUDTFWrapperContextTest {
    private static final LogicalType INT = new IntType(false);
    private static final RowType ONE_INT = RowType.of(INT);

    @BeforeAll
    static void prepareTmpDirectory() {
        new File(System.getProperty("java.io.tmpdir")).mkdirs();
    }

    @Test
    void materializesReusableInputWithStableReferencesAndClearsNullFields() throws Exception {
        RowType type = RowType.of(new IntType(), new VarCharType(), new VarCharType());
        RowData[] previous = {null};
        try (Fixture fixture = new Fixture(type, type, (input, out) -> {
            assertTrue(input instanceof GenericRowData, "Generated function must not receive an Arrow view");
            if (previous[0] != null) {
                assertSame(previous[0], input, "Reuse the input row container");
            }
            previous[0] = input;
            for (int i = 1; i < 3; i++) {
                if (!input.isNullAt(i)) {
                    assertSame(input.getString(i), input.getString(i), "Getters return cached references");
                }
            }
            out.collect(input);
        })) {
            fixture.start(
                    GenericRowData.of(7, StringData.fromString("中文😀"), StringData.fromString("b")),
                    GenericRowData.of(null, null, StringData.fromString("c")));
            List<RowData> rows = fixture.read(false);
            RowData first = rows.get(0).getRow(1, 3);
            assertEquals(7, first.getInt(0));
            assertEquals("中文😀", first.getString(1).toString());
            assertEquals("b", first.getString(2).toString());
            RowData second = rows.get(1).getRow(1, 3);
            assertTrue(second.isNullAt(0));
            assertTrue(second.isNullAt(1));
            assertEquals("c", second.getString(2).toString());
            fixture.start(GenericRowData.of(9, StringData.fromString("next"), null));
            RowData next = fixture.read(false).get(0).getRow(1, 3);
            assertEquals(9, next.getInt(0));
            assertEquals("next", next.getString(1).toString());
            assertTrue(next.isNullAt(2));
        }
    }

    @Test
    void writesMultiColumnRowsImmediatelyAndResetsCursor() throws Exception {
        RowType twoInts = RowType.of(INT, INT);
        GenericRowData reused = GenericRowData.of(0, 0);
        try (Fixture fixture = new Fixture(ONE_INT, twoInts, (input, out) -> {
            reused.setField(0, input.getInt(0) + 1);
            reused.setField(1, input.getInt(0) * 2);
            out.collect(reused);
        })) {
            fixture.start(GenericRowData.of(1), GenericRowData.of(3));
            List<RowData> rows = fixture.read(false);
            assertEquals(2, rows.size());
            assertEquals(0, rows.get(0).getInt(0));
            assertEquals(2, rows.get(0).getRow(1, 2).getInt(0));
            assertEquals(6, rows.get(1).getRow(1, 2).getInt(1));
            assertEquals(2, fixture.progress);
            assertTrue(fixture.read(false).isEmpty());
            fixture.start(GenericRowData.of(5));
            assertEquals(0, fixture.read(false).get(0).getInt(0));
            assertTrue(fixture.read(true).isEmpty());
        }
    }

    @Test
    void splitsBatchesWithoutRepeatingCalls() throws Exception {
        int batchSize = AuronAdaptor.getInstance().getAuronConfiguration().getInteger(AuronConfiguration.BATCH_SIZE);
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture(ONE_INT, ONE_INT, (input, out) -> {
            calls.incrementAndGet();
            out.collect(GenericRowData.of(input.getInt(0)));
        })) {
            GenericRowData[] input = new GenericRowData[batchSize + 1];
            for (int i = 0; i < input.length; i++) {
                input[i] = GenericRowData.of(i);
            }
            fixture.start(input);
            assertThrows(IllegalStateException.class, () -> fixture.start(GenericRowData.of(0)));
            int total = 0;
            while (total < input.length) {
                List<RowData> rows = fixture.read(false);
                assertTrue(!rows.isEmpty() && rows.size() <= batchSize);
                for (RowData row : rows) {
                    assertEquals(total, row.getInt(0));
                    assertEquals(total++, row.getRow(1, 1).getInt(0));
                }
                assertEquals(total, fixture.progress);
            }
            assertEquals(input.length, calls.get());
        }
    }

    @Test
    void preallocatesStringChildAndBalancesMemoryLimitedBatches() throws Exception {
        LogicalType string = new VarCharType();
        String value = new String(new char[1000]).replace('\0', 'a');
        String expected = value + "x" + value + "x";
        AtomicInteger calls = new AtomicInteger();
        Collector<?>[] previous = {null};
        VarCharVector[] outputVector = {null};
        try (Fixture fixture = new Fixture(RowType.of(string, string), RowType.of(string), (input, out) -> {
            if (out != previous[0]) {
                previous[0] = out;
                java.lang.reflect.Field field = out.getClass().getDeclaredField("val$writer");
                field.setAccessible(true);
                outputVector[0] = (VarCharVector) ((FlinkArrowWriter) field.get(out))
                        .getRoot()
                        .getVector(1)
                        .getChildrenFromFields()
                        .get(0);
            }
            long before = outputVector[0].getDataBuffer().capacity();
            out.collect(GenericRowData.of(StringData.fromString(expected)));
            assertEquals(before, outputVector[0].getDataBuffer().capacity(), "No data buffer growth is needed");
            calls.incrementAndGet();
        })) {
            int count = 8192;
            GenericRowData[] input = new GenericRowData[count];
            for (int i = 0; i < count; i++) {
                input[i] = GenericRowData.of(StringData.fromString(value), StringData.fromString(value));
            }
            fixture.start(input);
            List<Integer> batches = new ArrayList<>();
            int total = 0;
            while (total < count) {
                List<RowData> rows = fixture.read(false);
                assertTrue(!rows.isEmpty());
                batches.add(rows.size());
                for (RowData row : rows) {
                    assertEquals(total++, row.getInt(0));
                    assertEquals(expected, row.getRow(1, 1).getString(0).toString());
                }
            }
            assertEquals(count, calls.get());
            assertTrue(batches.size() > 1, "Keep the configured memory budget instead of raising it");
            assertTrue(
                    java.util.Collections.max(batches) - java.util.Collections.min(batches) <= 1, "No tiny tail batch");
        }
    }

    @Test
    void preallocatesIndependentStringOutputsWithoutMultiplyingInputSize() throws Exception {
        RowType type = RowType.of(new VarCharType(), new VarCharType(), new VarCharType());
        String value = "a".repeat(1000);
        String expected = value + "x";
        Collector<?>[] previous = {null};
        List<VarCharVector> vectors = new ArrayList<>();
        try (Fixture fixture = new Fixture(type, type, (input, out) -> {
            if (out != previous[0]) {
                previous[0] = out;
                java.lang.reflect.Field field = out.getClass().getDeclaredField("val$writer");
                field.setAccessible(true);
                vectors.clear();
                for (org.apache.arrow.vector.FieldVector vector : ((FlinkArrowWriter) field.get(out))
                        .getRoot()
                        .getVector(1)
                        .getChildrenFromFields()) {
                    vectors.add((VarCharVector) vector);
                }
            }
            long[] capacities = vectors.stream()
                    .mapToLong(vector -> vector.getDataBuffer().capacity())
                    .toArray();
            out.collect(GenericRowData.of(
                    StringData.fromString(expected), StringData.fromString(expected), StringData.fromString(expected)));
            for (int i = 0; i < vectors.size(); i++) {
                assertEquals(capacities[i], vectors.get(i).getDataBuffer().capacity(), "No data buffer growth");
            }
        })) {
            GenericRowData[] input = new GenericRowData[8192];
            java.util.Arrays.fill(
                    input,
                    GenericRowData.of(
                            StringData.fromString(value), StringData.fromString(value), StringData.fromString(value)));
            fixture.start(input);
            List<Integer> batches = new ArrayList<>();
            int total = 0;
            while (total < input.length) {
                List<RowData> rows = fixture.read(false);
                assertTrue(!rows.isEmpty());
                batches.add(rows.size());
                for (RowData row : rows) {
                    assertEquals(total++, row.getInt(0));
                    for (int i = 0; i < 3; i++) {
                        assertEquals(expected, row.getRow(1, 3).getString(i).toString());
                    }
                }
            }
            assertEquals(input.length, total);
            assertTrue(batches.size() <= 8, "Input bytes must not be counted once for every output column");
            assertTrue(java.util.Collections.max(batches) - java.util.Collections.min(batches) <= 1);
        }
    }

    @Test
    void usesObservedOutputSizesForLargeInputAndAllNullColumns() throws Exception {
        RowType inputType = RowType.of(new VarCharType());
        RowType outputType = RowType.of(new VarCharType(), new VarCharType());
        try (Fixture fixture = new Fixture(
                inputType,
                outputType,
                (input, out) -> out.collect(GenericRowData.of(null, StringData.fromString("x"))))) {
            GenericRowData input = GenericRowData.of(StringData.fromString("a".repeat(1000)));
            fixture.start(input, input);
            assertEquals(2, fixture.read(false).size());
            GenericRowData[] batch = new GenericRowData[8192];
            java.util.Arrays.fill(batch, input);
            fixture.start(batch);
            List<RowData> rows = fixture.read(false);
            assertEquals(batch.length, rows.size(), "Observed small outputs must override the large input hint");
            for (int i = 0; i < rows.size(); i++) {
                assertEquals(i, rows.get(i).getInt(0));
                RowData output = rows.get(i).getRow(1, 2);
                assertTrue(output.isNullAt(0));
                assertEquals("x", output.getString(1).toString());
            }
        }
    }

    @Test
    void handlesNestedVariableWidthFieldsNullRowsAndUnexpectedExpansion() throws Exception {
        RowType nested = RowType.of(new VarCharType(), new VarBinaryType());
        RowType output = RowType.of(nested);
        try (Fixture fixture = new Fixture(ONE_INT, output, (input, out) -> {
            int size = input.getInt(0);
            if (size == 0) {
                out.collect(new GenericRowData(1));
            } else {
                byte[] bytes = new byte[size];
                java.util.Arrays.fill(bytes, (byte) 'x');
                out.collect(GenericRowData.of(GenericRowData.of(StringData.fromBytes(bytes), bytes)));
            }
        })) {
            for (int size : new int[] {100, 100000, 10}) {
                fixture.start(GenericRowData.of(size), GenericRowData.of(0));
                List<RowData> rows = fixture.read(false);
                assertEquals(2, rows.size());
                RowData value = rows.get(0).getRow(1, 1).getRow(0, 2);
                assertEquals(size, value.getString(0).toBytes().length);
                assertEquals(size, value.getBinary(1).length);
                assertTrue(rows.get(1).getRow(1, 1).isNullAt(0));
            }
        }
    }

    @Test
    void supportsEmptyAndZeroColumnInputBatches() throws Exception {
        try (Fixture fixture = new Fixture(RowType.of(), ONE_INT, (input, out) -> out.collect(GenericRowData.of(7)))) {
            fixture.start();
            assertTrue(fixture.read(false).isEmpty());
            fixture.start(new GenericRowData(0), new GenericRowData(0));
            assertEquals(2, fixture.read(false).size());
            assertTrue(fixture.read(true).isEmpty());
        }
    }

    @Test
    void preservesOneRowForNullResult() throws Exception {
        try (Fixture fixture =
                new Fixture(ONE_INT, RowType.of(new IntType()), (input, out) -> out.collect(new GenericRowData(1)))) {
            fixture.start(GenericRowData.of(1));
            RowData row = fixture.read(false).get(0);
            assertTrue(!row.isNullAt(1) && row.getRow(1, 1).isNullAt(0));
        }
    }

    @Test
    void rejectsMissingOrMultipleResultsAndCannotRetry() throws Exception {
        FlatMapFunction<RowData, RowData> missing = (input, out) -> {};
        FlatMapFunction<RowData, RowData> multiple = (input, out) -> {
            out.collect(GenericRowData.of(1));
            out.collect(GenericRowData.of(2));
        };
        for (FlatMapFunction<RowData, RowData> function : java.util.Arrays.asList(missing, multiple)) {
            try (Fixture fixture = new Fixture(ONE_INT, ONE_INT, function)) {
                fixture.start(GenericRowData.of(1));
                assertThrows(IllegalStateException.class, () -> fixture.read(false));
                assertThrows(IllegalStateException.class, () -> fixture.read(false));
            }
        }
    }

    @Test
    void closesOwnedFunctionOnlyOnceAfterFailure() throws Exception {
        AtomicInteger closes = new AtomicInteger();
        RichFlatMapFunction<RowData, RowData> function = new RichFlatMapFunction<RowData, RowData>() {
            @Override
            public void flatMap(RowData input, Collector<RowData> collector) {
                throw new IllegalArgumentException("user failure");
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        try (Fixture fixture = new Fixture(ONE_INT, ONE_INT, function)) {
            fixture.start(GenericRowData.of(1));
            assertThrows(IllegalArgumentException.class, () -> fixture.read(false));
            fixture.context.close();
            assertEquals(1, closes.get());
        }
        assertEquals(1, closes.get());
    }

    @Test
    void propagatesCheckedFailureAndStopsCallbacks() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Fixture fixture = new Fixture(ONE_INT, ONE_INT, (input, out) -> {
            calls.incrementAndGet();
            throw new Exception("user failure");
        })) {
            fixture.start(GenericRowData.of(1));
            assertThrows(RuntimeException.class, () -> fixture.read(false));
            assertThrows(IllegalStateException.class, () -> fixture.read(false));
            assertEquals(1, calls.get());
        }
        try (Fixture fixture = new Fixture(ONE_INT, ONE_INT, (input, out) -> out.collect(input))) {
            fixture.context.stop();
            assertThrows(IllegalStateException.class, () -> fixture.start(GenericRowData.of(1)));
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final RowType inputType;
        private final RowType ffiType;
        private final MergedUDTFWrapperContext context;
        private final BufferAllocator allocator =
                FlinkArrowUtils.getRootAllocator().newChildAllocator("MergedUDTFTest", 0, Long.MAX_VALUE);
        private final DictionaryProvider dictionaries = new DictionaryProvider.MapDictionaryProvider();
        private int progress;

        private Fixture(RowType inputType, RowType outputType, FlatMapFunction<RowData, RowData> function) {
            this.inputType = inputType;
            ffiType = RowType.of(new LogicalType[] {INT, outputType.copy(false)}, new String[] {"id", "element"});
            context = new MergedUDTFWrapperContext(function, inputType, outputType);
        }

        private void start(GenericRowData... rows) {
            try (VectorSchemaRoot root = VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(inputType), allocator);
                    ArrowArray array = ArrowArray.allocateNew(allocator)) {
                FlinkArrowWriter writer = FlinkArrowWriter.create(root, inputType, rows.length, 0);
                for (GenericRowData row : rows) {
                    writer.write(row);
                }
                writer.finish();
                root.setRowCount(rows.length);
                Data.exportVectorSchemaRoot(allocator, root, dictionaries, array);
                try {
                    context.evalStart(array.memoryAddress());
                } finally {
                    array.release(); // Rejected imports remain owned by the caller.
                }
            }
        }

        private List<RowData> read(boolean terminate) {
            List<RowData> rows = new ArrayList<>();
            try (VectorSchemaRoot root = VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(ffiType), allocator);
                    ArrowArray array = ArrowArray.allocateNew(allocator)) {
                if (terminate) {
                    context.terminateLoop(array.memoryAddress());
                } else {
                    progress = context.evalLoop(array.memoryAddress());
                }
                Data.importIntoVectorSchemaRoot(allocator, array, root, dictionaries);
                try (FlinkArrowReader reader = FlinkArrowReader.create(root, ffiType)) {
                    for (int i = 0; i < root.getRowCount(); i++) {
                        rows.add(InternalSerializers.create(ffiType).copy(reader.read(i)));
                    }
                }
            }
            return rows;
        }

        @Override
        public void close() throws Exception {
            try {
                context.close();
            } finally {
                allocator.close();
            }
        }
    }
}
