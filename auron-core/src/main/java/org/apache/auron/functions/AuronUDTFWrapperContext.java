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
package org.apache.auron.functions;

public interface AuronUDTFWrapperContext {

    /**
     * Imports a parameter batch and initializes its evaluation state.
     *
     * @param inputPtr native pointer to the input ArrowArray
     */
    void evalStart(long inputPtr);

    /**
     * Exports the next batch of generated rows.
     *
     * @param outputPtr native pointer to an ArrowArray to populate
     * @return index of the next input row not fully consumed
     */
    int evalLoop(long outputPtr);

    /**
     * Exports the next batch of results produced at end of input.
     * Exports an empty array when no results remain.
     *
     * @param outputPtr native pointer to an ArrowArray to populate
     */
    void terminateLoop(long outputPtr);
}
