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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
import java.util.UUID;

public final class FlinkUdtfToken {
    private static final int MAGIC = 0x46555454;
    private final UUID owner;
    private final long contextId;

    public FlinkUdtfToken(UUID owner, long contextId) {
        this.owner = Objects.requireNonNull(owner, "owner");
        if (contextId < 0) {
            throw new IllegalArgumentException("Negative context ID");
        }
        this.contextId = contextId;
    }

    public byte[] encode() {
        return ByteBuffer.allocate(32)
                .putInt(MAGIC)
                .putInt(1)
                .putLong(owner.getMostSignificantBits())
                .putLong(owner.getLeastSignificantBits())
                .putLong(contextId)
                .array();
    }

    public static FlinkUdtfToken decode(ByteBuffer input) {
        ByteBuffer buffer = input.duplicate().order(ByteOrder.BIG_ENDIAN);
        if (buffer.remaining() != 32 || buffer.getInt() != MAGIC || buffer.getInt() != 1) {
            throw new IllegalArgumentException("Invalid UDTF token");
        }
        return new FlinkUdtfToken(new UUID(buffer.getLong(), buffer.getLong()), buffer.getLong());
    }

    public String registryKey() {
        return "flink-udtf:" + owner + ":" + contextId;
    }
}
