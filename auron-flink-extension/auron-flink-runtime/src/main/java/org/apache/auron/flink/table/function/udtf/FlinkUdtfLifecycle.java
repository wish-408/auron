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

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.auron.flink.runtime.operator.AuronPlanTreeRewriter;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.functions.util.FunctionUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.FlinkRuntimeException;

/** One subtask owns compilation, open, registration and close for all generated groups. */
public final class FlinkUdtfLifecycle implements AutoCloseable {
    private final UUID owner = UUID.randomUUID();
    private final List<MergedUDTFWrapperContext> contexts = new CopyOnWriteArrayList<>();
    private final List<FlinkUdtfToken> tokens = new CopyOnWriteArrayList<>();
    private volatile boolean stopped;
    private boolean closed;

    public synchronized PhysicalPlanNode openAndBind(PhysicalPlanNode plan, RuntimeContext runtimeContext) {
        if (stopped || closed || !contexts.isEmpty()) {
            throw new IllegalStateException("UDTF lifecycle cannot be opened again");
        }
        try {
            return AuronPlanTreeRewriter.rewriteGeneratedGroups(plan, udtf -> {
                FlatMapFunction<RowData, RowData> function = null;
                MergedUDTFWrapperContext context = null;
                try {
                    FlinkUdfGroupPayload payload = FlinkUdfGroupPayload.decode(
                            ByteBuffer.wrap(udtf.getSerialized().toByteArray()),
                            runtimeContext.getUserCodeClassLoader());
                    function = payload.generatedFunction.newInstance(runtimeContext.getUserCodeClassLoader());
                    FunctionUtils.setFunctionRuntimeContext(function, runtimeContext);
                    FunctionUtils.openFunction(function, new Configuration());
                    context = new MergedUDTFWrapperContext(function, payload.inputRowType, payload.outputRowType);
                    FlinkUdtfToken token = new FlinkUdtfToken(owner, tokens.size());
                    UdtfRegistry.register(token, context);
                    contexts.add(context);
                    tokens.add(token);
                    if (stopped) {
                        context.stop();
                        throw new IllegalStateException("UDTF lifecycle stopped during initialization");
                    }
                    return udtf.toBuilder()
                            .setSerialized(ByteString.copyFrom(token.encode()))
                            .build();
                } catch (Throwable failure) {
                    // Once registered the outer rollback owns cleanup; otherwise close locally.
                    if (context == null || !contexts.contains(context)) {
                        try {
                            if (context != null) {
                                context.close();
                            } else if (function != null) {
                                FunctionUtils.closeFunction(function);
                            }
                        } catch (Throwable cleanupFailure) {
                            if (cleanupFailure != failure) {
                                failure.addSuppressed(cleanupFailure);
                            }
                        }
                    }
                    if (failure instanceof Error) {
                        throw (Error) failure;
                    }
                    throw failure instanceof RuntimeException
                            ? (RuntimeException) failure
                            : new FlinkRuntimeException(failure);
                }
            });
        } catch (Throwable failure) {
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
            throw failure instanceof RuntimeException ? (RuntimeException) failure : new FlinkRuntimeException(failure);
        }
    }

    public void stop() {
        stopped = true;
        for (MergedUDTFWrapperContext context : contexts) {
            context.stop();
        }
        for (FlinkUdtfToken token : tokens) {
            UdtfRegistry.remove(token);
        }
    }

    @Override
    public synchronized void close() throws Exception {
        stopped = true;
        if (closed) {
            return;
        }
        closed = true;
        Throwable failure = null;
        for (int i = contexts.size() - 1; i >= 0; i--) {
            UdtfRegistry.remove(tokens.get(i));
            try {
                contexts.get(i).close();
            } catch (Throwable error) {
                if (failure == null) {
                    failure = error;
                } else if (error != failure) {
                    failure.addSuppressed(error);
                }
            }
        }
        contexts.clear();
        tokens.clear();
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure != null) {
            throw new FlinkRuntimeException(failure);
        }
    }
}
