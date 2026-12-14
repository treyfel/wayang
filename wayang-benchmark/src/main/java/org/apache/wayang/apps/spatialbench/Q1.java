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
import org.apache.wayang.spatial.data.WayangGeometry;

import java.util.List;

import static org.apache.wayang.apps.spatialbench.SpatialBench.on;

/**
 * SpatialBench Q1: the 100 trips that start closest to Sedona's city center, within 0.45 degrees (about 50 km).
 * <p>
 * Wayang has no distance predicate, so the spatial filter keeps the trips in the square around the circle, and an
 * exact distance check removes those in its corners.
 * <p>
 * Args: see {@link SpatialBench}.
 */
public class Q1 {

    private static final double CENTER_LON = -111.7610, CENTER_LAT = 34.8697, RADIUS = 0.45;

    public static void main(String[] args) {
        SpatialBench.run("Q1", args, Q1::run);
    }

    static List<Record> run(SpatialBench bench) {
        final WayangGeometry square = SpatialBenchFunctions.box(
                CENTER_LON - RADIUS, CENTER_LAT - RADIUS, CENTER_LON + RADIUS, CENTER_LAT + RADIUS);
        return bench.filter(on("trip", "t_pickuploc"), square, "t_tripkey", "t_pickuptime", "t_pickuploc")
                .map(SpatialBenchFunctions.pickupWithDistanceTo(CENTER_LON, CENTER_LAT)).withTargetPlatform(bench.udfPlatform)
                .filter(SpatialBenchFunctions.atMost(4, RADIUS)).withTargetPlatform(bench.udfPlatform)
                .sort(SpatialBenchFunctions.ascending(4, 0)).withTargetPlatform(bench.udfPlatform)
                .collect().stream().limit(100).toList();
    }
}
