/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.wayang.apps.spatialbench;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.core.api.spatial.SpatialPredicate;

import java.util.List;

import static org.apache.wayang.apps.spatialbench.SpatialBench.on;

/**
 * SpatialBench Q9: the 100 pairs of buildings that overlap the most, by intersection over union.
 * <p>
 * Args: see {@link SpatialBench}.
 */
public class Q9 {

    public static void main(String[] args) {
        SpatialBench.run("Q9", args, Q9::run);
    }

    static List<Record> run(SpatialBench bench) {
        return bench.join(
                        on("building", "b_boundary"), SpatialPredicate.INTERSECTS, on("other_building", "o_boundary"),
                        "b_buildingkey", "b_boundary", "o_buildingkey", "o_boundary")
                .filter(SpatialBenchFunctions.isOrderedPair()).withTargetPlatform(bench.udfPlatform)
                .map(SpatialBenchFunctions.overlap()).withTargetPlatform(bench.udfPlatform)
                .sort(SpatialBenchFunctions.descending(5, 0, 1)).withTargetPlatform(bench.udfPlatform)
                .collect().stream().limit(100).toList();
    }
}
