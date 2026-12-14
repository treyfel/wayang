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
 * SpatialBench Q8: the 100 buildings with the most trips that start within 0.0045 degrees (about 500 m).
 * <p>
 * Wayang has no distance join, so the spatial join finds the trips in the buildings' enlarged bounding boxes, and an
 * exact distance check follows.
 * <p>
 * Args: see {@link SpatialBench}.
 */
public class Q8 {

    private static final double RADIUS = 0.0045;

    public static void main(String[] args) {
        SpatialBench.run("Q8", args, Q8::run);
    }

    static List<Record> run(SpatialBench bench) {
        return bench.join(
                        on("trip", "t_pickuploc"), SpatialPredicate.INTERSECTS, on("building", "b_boundary").expandedBy(RADIUS),
                        "b_buildingkey", "b_name", "b_boundary", "t_pickuploc")
                .map(SpatialBenchFunctions.pickupNearBuilding()).withTargetPlatform(bench.udfPlatform)
                .filter(SpatialBenchFunctions.atMost(3, RADIUS)).withTargetPlatform(bench.udfPlatform)
                .reduceByKey(SpatialBenchFunctions.key(0), SpatialBenchFunctions.sum()).withTargetPlatform(bench.udfPlatform)
                .sort(SpatialBenchFunctions.descending(2, 0)).withTargetPlatform(bench.udfPlatform)
                .collect().stream().limit(100)
                .map(row -> new Record(row.getField(0), row.getField(1), row.getField(2)))
                .toList();
    }
}
