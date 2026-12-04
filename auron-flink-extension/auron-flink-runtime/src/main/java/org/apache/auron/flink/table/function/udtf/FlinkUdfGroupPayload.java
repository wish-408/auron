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

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.generated.GeneratedFunction;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;

/** Planner-produced description; compilation and UDF initialization belong to the task owner. */
public final class FlinkUdfGroupPayload implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final int MAGIC = 0x46474350;
    private static final int VERSION = 1;
    private static final int MAX_BYTES = 16 * 1024 * 1024;

    public final String scope;
    public final GeneratedFunction<FlatMapFunction<RowData, RowData>> generatedFunction;
    public final RowType inputRowType;
    public final RowType outputRowType;

    public FlinkUdfGroupPayload(
            String scope,
            GeneratedFunction<FlatMapFunction<RowData, RowData>> generatedFunction,
            RowType inputRowType,
            RowType outputRowType) {
        this.scope = Objects.requireNonNull(scope, "scope");
        this.generatedFunction = Objects.requireNonNull(generatedFunction, "generatedFunction");
        this.inputRowType = Objects.requireNonNull(inputRowType, "inputRowType");
        this.outputRowType = Objects.requireNonNull(outputRowType, "outputRowType");
        if (scope.isEmpty() || outputRowType.getFieldCount() == 0) {
            throw new IllegalArgumentException("A group requires a scope and at least one output field");
        }
    }

    public byte[] encode() throws IOException {
        byte[] descriptor = InstantiationUtil.serializeObject(this);
        if (descriptor.length > MAX_BYTES) {
            throw new IllegalArgumentException("Generated group payload exceeds size limit");
        }
        return ByteBuffer.allocate(8 + descriptor.length)
                .putInt(MAGIC)
                .putInt(VERSION)
                .put(descriptor)
                .array();
    }

    public static FlinkUdfGroupPayload decode(ByteBuffer input, ClassLoader classLoader)
            throws IOException, ClassNotFoundException {
        ByteBuffer buffer = input.duplicate().order(ByteOrder.BIG_ENDIAN);
        if (buffer.remaining() <= 8
                || buffer.remaining() > MAX_BYTES + 8
                || buffer.getInt() != MAGIC
                || buffer.getInt() != VERSION) {
            throw new IllegalArgumentException("Invalid generated group payload header or length");
        }
        byte[] descriptor = new byte[buffer.remaining()];
        buffer.get(descriptor);
        Object decoded = InstantiationUtil.deserializeObject(descriptor, classLoader);
        if (!(decoded instanceof FlinkUdfGroupPayload)) {
            throw new IllegalArgumentException("Not a generated group payload");
        }
        FlinkUdfGroupPayload payload = (FlinkUdfGroupPayload) decoded;
        // Validate the descriptor before compiling or opening the generated function.
        return new FlinkUdfGroupPayload(
                payload.scope, payload.generatedFunction, payload.inputRowType, payload.outputRowType);
    }
}
