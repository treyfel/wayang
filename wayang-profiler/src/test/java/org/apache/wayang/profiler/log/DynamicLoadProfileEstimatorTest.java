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

package org.apache.wayang.profiler.log;

import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.optimizer.cardinality.CardinalityEstimate;
import org.apache.wayang.core.optimizer.costs.EstimationContext;
import org.apache.wayang.core.optimizer.costs.LoadProfile;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimators;
import org.apache.wayang.core.optimizer.costs.SimpleEstimationContext;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DynamicLoadProfileEstimatorTest {

    private static final String KEY = "wayang.test.op.load";

    private static final String TEMPLATE =
            "{\"type\":\"mathex\", \"in\":1, \"out\":1, \"cpu\":\"?*in0\", \"disk\":\"?*in0\", \"network\":\"?*out0\"}";

    private static final EstimationContext CONTEXT = new SimpleEstimationContext(
            new CardinalityEstimate[]{new CardinalityEstimate(100, 100, 1d)},
            new CardinalityEstimate[]{new CardinalityEstimate(7, 7, 1d)},
            new HashMap<>(), 1);

    /** A fitted estimator with cpu = 2*in0, disk = 3*in0, network = 5*out0. */
    private static Fixture fitted() {
        final OptimizationSpace space = new OptimizationSpace();
        final DynamicLoadProfileEstimator estimator = DynamicLoadProfileEstimators.createFromTemplate(KEY, TEMPLATE, space);
        final Individual individual = space.createRandomIndividual(new Random(0));
        individual.setGene(space.getVariable(KEY + ".cpu[0]").getIndex(), 2, 1d);
        individual.setGene(space.getVariable(KEY + ".disk[0]").getIndex(), 3, 1d);
        individual.setGene(space.getVariable(KEY + ".network[0]").getIndex(), 5, 1d);
        return new Fixture(estimator, individual);
    }

    @Test
    void estimatesDiskAndNetworkSeparately() {
        final Fixture f = fitted();
        final LoadProfile load = f.estimator.estimate(new DynamicEstimationContext(f.individual, CONTEXT));
        assertEquals(200, load.getCpuUsage().getLowerEstimate());
        assertEquals(300, load.getDiskUsage().getLowerEstimate());
        assertEquals(35, load.getNetworkUsage().getLowerEstimate());
    }

    @Test
    void learnedConfigurationEstimatesLikeTheProfiler() {
        final Fixture f = fitted();
        final LoadProfile internal = f.estimator.estimate(new DynamicEstimationContext(f.individual, CONTEXT));

        final String learned = f.estimator.toJsonConfig(f.individual);
        final Configuration configuration = new Configuration();
        // The written configuration names the network load "net"; Wayang reads "network".
        configuration.setProperty(KEY, learned.substring(learned.indexOf('{'))
                .replace("\\\n", "").replace("\"net\":", "\"network\":"));
        final LoadProfile written = LoadProfileEstimators.createFromSpecification(KEY, configuration).estimate(CONTEXT);

        assertEquals(internal.getCpuUsage().getLowerEstimate(), written.getCpuUsage().getLowerEstimate());
        assertEquals(internal.getDiskUsage().getLowerEstimate(), written.getDiskUsage().getLowerEstimate());
        assertEquals(internal.getNetworkUsage().getLowerEstimate(), written.getNetworkUsage().getLowerEstimate());
    }

    private static final class Fixture {
        final DynamicLoadProfileEstimator estimator;
        final Individual individual;

        Fixture(DynamicLoadProfileEstimator estimator, Individual individual) {
            this.estimator = estimator;
            this.individual = individual;
        }
    }
}
