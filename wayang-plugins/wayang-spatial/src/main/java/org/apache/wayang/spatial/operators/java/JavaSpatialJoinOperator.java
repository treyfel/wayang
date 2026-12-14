/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.wayang.spatial.operators.java;

import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.SpatialJoinOperator;
import org.apache.wayang.core.api.spatial.SpatialGeometry;
import org.apache.wayang.core.api.spatial.SpatialPredicate;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.optimizer.cardinality.CardinalityEstimate;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.java.channels.CollectionChannel;
import org.apache.wayang.java.channels.StreamChannel;
import org.apache.wayang.java.execution.JavaExecutor;
import org.apache.wayang.java.operators.JavaExecutionOperator;
import org.apache.wayang.spatial.data.WayangGeometry;
import org.apache.wayang.spatial.function.JtsSpatialPredicate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.index.strtree.STRtree;

import java.lang.ref.SoftReference;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Java implementation of the {@link SpatialJoinOperator}. It indexes the bounding boxes of the input that is estimated
 * to be smaller, streams the other one, and tests the exact predicate on the pairs whose boxes intersect.
 */
public class JavaSpatialJoinOperator<InputType0, InputType1>
        extends SpatialJoinOperator<InputType0, InputType1>
        implements JavaExecutionOperator {

    public JavaSpatialJoinOperator(TransformationDescriptor<InputType0, ? extends SpatialGeometry> keyDescriptor0,
                                   TransformationDescriptor<InputType1, ? extends SpatialGeometry> keyDescriptor1,
                                   DataSetType<InputType0> inputType0,
                                   DataSetType<InputType1> inputType1,
                                   SpatialPredicate predicate) {
        super(keyDescriptor0, keyDescriptor1, inputType0, inputType1, predicate);
    }

    public JavaSpatialJoinOperator(FunctionDescriptor.SerializableFunction<InputType0, ? extends SpatialGeometry> keyExtractor0,
                               FunctionDescriptor.SerializableFunction<InputType1, ? extends SpatialGeometry> keyExtractor1,
                               Class<InputType0> input0Class,
                               Class<InputType1> input1Class,
                               SpatialPredicate predicate) {
        super(keyExtractor0, keyExtractor1, input0Class, input1Class, predicate);
    }


    public JavaSpatialJoinOperator(SpatialJoinOperator<InputType0, InputType1> that) {
        super(that);
    }

    @Override
    public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            ChannelInstance[] inputs,
            ChannelInstance[] outputs,
            JavaExecutor javaExecutor,
            OptimizationContext.OperatorContext operatorContext) {

        assert inputs.length == this.getNumInputs();
        assert outputs.length == this.getNumOutputs();

        final Function<InputType0, ? extends SpatialGeometry> keyExtractor0 =
                javaExecutor.getCompiler().compile(this.keyDescriptor0);
        final Function<InputType1, ? extends SpatialGeometry> keyExtractor1 =
                javaExecutor.getCompiler().compile(this.keyDescriptor1);

        final Stream<InputType0> leftStream =
                ((org.apache.wayang.java.channels.JavaChannelInstance) inputs[0])
                        .provideStream();
        final Stream<InputType1> rightStream =
                ((org.apache.wayang.java.channels.JavaChannelInstance) inputs[1])
                        .provideStream();

        final JtsSpatialPredicate predicate = JtsSpatialPredicate.of(this.predicateType);
        final Stream<Tuple2<InputType0, InputType1>> joinStream = isFirstInputSmaller(operatorContext)
                ? join(rightStream, keyExtractor1, leftStream, keyExtractor0, predicate.converse(),
                        (right, left) -> new Tuple2<>(left, right))
                : join(leftStream, keyExtractor0, rightStream, keyExtractor1, predicate, Tuple2::new);

        // Push the result into the output channel.
        ((org.apache.wayang.java.channels.StreamChannel.Instance) outputs[0]).accept(joinStream);

        // Use the standard lazy-execution lineage modeling.
        return ExecutionOperator.modelLazyExecution(inputs, outputs, operatorContext);
    }

    private static boolean isFirstInputSmaller(OptimizationContext.OperatorContext operatorContext) {
        final CardinalityEstimate first = operatorContext.getInputCardinality(0);
        final CardinalityEstimate second = operatorContext.getInputCardinality(1);
        return first != null && second != null
                && first.getGeometricMeanEstimate() < second.getGeometricMeanEstimate();
    }

    /**
     * Joins a streamed input with an input that is indexed right away.
     *
     * @param predicate tested on (streamed geometry, indexed geometry)
     * @param combiner  creates a result from a streamed and an indexed element
     */
    private static <S, I, R> Stream<R> join(Stream<S> streamed, Function<S, ? extends SpatialGeometry> streamedKey,
                                            Stream<I> indexed, Function<I, ? extends SpatialGeometry> indexedKey,
                                            JtsSpatialPredicate predicate, BiFunction<S, I, R> combiner) {
        final STRtree index = new STRtree();
        indexed.forEach(element -> {
            final Geometry geometry = toJts(indexedKey.apply(element));
            if (geometry != null) {
                index.insert(geometry.getEnvelopeInternal(), new IndexedElement<>(element, geometry));
            }
        });
        index.build();

        return streamed.flatMap(element -> {
            final Geometry geometry = toJts(streamedKey.apply(element));
            if (geometry == null) return Stream.empty();

            @SuppressWarnings("unchecked")
            final List<IndexedElement<I>> candidates = index.query(geometry.getEnvelopeInternal());
            if (candidates.isEmpty()) return Stream.empty();

            final Predicate<IndexedElement<I>> test = createTest(geometry, predicate);
            return candidates.stream().filter(test).map(candidate -> combiner.apply(element, candidate.element));
        });
    }

    /**
     * Creates the exact test of a streamed geometry against its candidates. It prepares the geometry with more points
     * of each pair, if the predicate allows to choose, so that large polygons are not analyzed anew for every pair.
     */
    private static <I> Predicate<IndexedElement<I>> createTest(Geometry streamed, JtsSpatialPredicate predicate) {
        final JtsSpatialPredicate converse = predicate.converse();
        if (!converse.isPreparable()) {
            return candidate -> candidate.against(predicate).test(streamed);
        }
        final Predicate<Geometry> preparedStreamed = converse.against(streamed);
        if (!predicate.isPreparable()) {
            return candidate -> preparedStreamed.test(candidate.geometry);
        }
        final int numPoints = streamed.getNumPoints();
        return candidate -> candidate.geometry.getNumPoints() >= numPoints
                ? candidate.against(predicate).test(streamed)
                : preparedStreamed.test(candidate.geometry);
    }

    private static Geometry toJts(SpatialGeometry geometry) {
        return geometry == null ? null : ((WayangGeometry) geometry).getGeometry();
    }

    /**
     * An element in the index. It keeps its geometry prepared between tests, but lets go of it when memory gets short,
     * because prepared polygons take several times the space of plain ones.
     */
    private static final class IndexedElement<T> {

        private final T element;

        private final Geometry geometry;

        private SoftReference<Predicate<Geometry>> test;

        private IndexedElement(T element, Geometry geometry) {
            this.element = element;
            this.geometry = geometry;
        }

        /**
         * @param predicate the same for all calls
         */
        private Predicate<Geometry> against(JtsSpatialPredicate predicate) {
            Predicate<Geometry> result = this.test == null ? null : this.test.get();
            if (result == null) {
                result = predicate.against(this.geometry);
                this.test = new SoftReference<>(result);
            }
            return result;
        }
    }

    @Override
    public List<ChannelDescriptor> getSupportedInputChannels(int index) {
        assert index <= this.getNumInputs() || (index == 0 && this.getNumInputs() == 0);
        if (this.getInput(index).isBroadcast()) return Collections.singletonList(CollectionChannel.DESCRIPTOR);
        return Arrays.asList(CollectionChannel.DESCRIPTOR, StreamChannel.DESCRIPTOR);
    }

    @Override
    public List<ChannelDescriptor> getSupportedOutputChannels(int index) {
        assert index <= this.getNumOutputs() || (index == 0 && this.getNumOutputs() == 0);
        return Collections.singletonList(StreamChannel.DESCRIPTOR);
    }

    @Override
    public String getLoadProfileEstimatorConfigurationKey() {
        return "wayang.java.spatialjoin.load";
    }
}
