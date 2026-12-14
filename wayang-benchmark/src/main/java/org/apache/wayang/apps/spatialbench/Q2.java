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
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.spatial.data.WayangGeometry;

import java.util.Collection;
import java.util.List;

import static org.apache.wayang.apps.spatialbench.SpatialBench.on;

/**
 * SpatialBench Q2: counts the trips that start within Coconino County, Arizona.
 * <p>
 * The spatial filter needs its query geometry when the plan is built, so the county is looked up by a first job
 * and the trips are filtered by a second one.
 * <p>
 * Args: see {@link SpatialBench}.
 */
public class Q2 {

    private static final String COUNTY = "Coconino County";

    public static void main(String[] args) {
        SpatialBench.run("Q2", args, Q2::run);
    }

    static List<Record> run(SpatialBench bench) {
        // Step 1: look up the county's boundary.
        final Collection<Record> zones = bench.lookup("zone", "z_name", COUNTY, "z_name", "z_boundary").collect();
        if (zones.isEmpty()) {
            throw new WayangException("No zone is named " + COUNTY + ".");
        }
        final WayangGeometry county = SpatialBenchFunctions.toGeometry(zones.iterator().next().getField(1));

        // Step 2: count the trips that start within it.
        return bench.filter(on("trip", "t_pickuploc"), county, "t_tripkey", "t_pickuploc")
                .count().withTargetPlatform(bench.udfPlatform)
                .collect().stream().map(count -> new Record(count)).toList();
    }
}
