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

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.auron.functions.AuronUDTFWrapperContext;

public final class UdtfRegistry {
    private static final ConcurrentHashMap<String, MergedUDTFWrapperContext> CONTEXTS = new ConcurrentHashMap<>();

    private UdtfRegistry() {}

    public static void register(FlinkUdtfToken token, MergedUDTFWrapperContext context) {
        if (CONTEXTS.putIfAbsent(token.registryKey(), Objects.requireNonNull(context, "context")) != null) {
            throw new IllegalStateException("UDTF token already registered");
        }
    }

    public static AuronUDTFWrapperContext lookup(FlinkUdtfToken token) {
        MergedUDTFWrapperContext context = CONTEXTS.get(token.registryKey());
        if (context == null) {
            throw new IllegalStateException("UDTF token is not registered or has been removed");
        }
        return context;
    }

    public static void remove(FlinkUdtfToken token) {
        CONTEXTS.remove(token.registryKey());
    }
}
