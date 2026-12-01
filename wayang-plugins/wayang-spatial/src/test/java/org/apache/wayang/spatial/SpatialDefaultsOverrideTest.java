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

package org.apache.wayang.spatial;

import org.apache.wayang.core.api.Configuration;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that a user's configuration overrides the spatial load profiles instead of being overwritten by them.
 */
class SpatialDefaultsOverrideTest {

    private static final String KEY = "wayang.java.spatialfilter.load";

    @Test
    void userConfigurationOverridesSpatialDefaults() {
        final Configuration configuration = new Configuration();
        configuration.setProperty(KEY, "user value");
        Spatial.plugin().configure(configuration);
        assertEquals("user value", configuration.getStringProperty(KEY));
    }

    @Test
    void spatialDefaultsApplyWithoutUserValue() {
        final Configuration configuration = new Configuration();
        Spatial.plugin().configure(configuration);
        assertTrue(configuration.getStringProperty(KEY).contains("\"cpu\""));
    }
}
