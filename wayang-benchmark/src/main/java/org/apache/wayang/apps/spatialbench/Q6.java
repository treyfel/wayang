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
import org.apache.wayang.spatial.data.WayangGeometry;

import java.util.List;

import static org.apache.wayang.apps.spatialbench.SpatialBench.on;

/**
 * SpatialBench Q6: trips per zone, with their average distance and duration, for the zones around Sedona's city center.
 * <p>
 * Args: see {@link SpatialBench}.
 */
public class Q6 {

    public static void main(String[] args) {
        SpatialBench.run("Q6", args, Q6::run);
    }

    static List<Record> run(SpatialBench bench) {
        final WayangGeometry aroundSedona = SpatialBenchFunctions.box(-112.2110, 34.4197, -111.3110, 35.3197);
        return bench.join(
                        on("trip", "t_pickuploc"), SpatialPredicate.WITHIN, on("zone", "z_boundary").intersecting(aroundSedona),
                        "z_zonekey", "z_name", "t_pickuptime", "t_dropofftime", "t_distance")
                .map(SpatialBenchFunctions.tripOfZone()).withTargetPlatform(bench.udfPlatform)
                .reduceByKey(SpatialBenchFunctions.key(0), SpatialBenchFunctions.sum()).withTargetPlatform(bench.udfPlatform)
                .map(SpatialBenchFunctions.averagesOfZone()).withTargetPlatform(bench.udfPlatform)
                .sort(SpatialBenchFunctions.descending(2, 0)).withTargetPlatform(bench.udfPlatform)
                .collect().stream().toList();
    }
}
