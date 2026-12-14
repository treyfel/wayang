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
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.core.function.FunctionDescriptor.SerializableBinaryOperator;
import org.apache.wayang.core.function.FunctionDescriptor.SerializableFunction;
import org.apache.wayang.core.function.FunctionDescriptor.SerializablePredicate;
import org.apache.wayang.spatial.data.WayangGeometry;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;

/**
 * The UDFs of the SpatialBench queries. They are kept apart from the apps, because Spark executors deserialize a
 * lambda through the class that defines it, and the apps reference the Java platform, which executors do not have.
 */
final class SpatialBenchFunctions {

    /** Scale of the decimal columns. */
    private static final int DECIMAL_SCALE = 5;

    private SpatialBenchFunctions() {
    }

    // ---------------------------------------------------------------------------------------------- Operators

    /**
     * Extracts the geometry from a WKB column.
     */
    static SerializableFunction<Record, WayangGeometry> geometry(int column) {
        return record -> toGeometry(record.getField(column));
    }

    /**
     * Extracts the geometry from a WKB column, or its bounding box enlarged by the margin, if there is one.
     */
    static SerializableFunction<Record, WayangGeometry> expandedGeometry(int column, double margin) {
        if (margin == 0) {
            return geometry(column);
        }
        return record -> {
            final Envelope envelope = toJts(record.getField(column)).getEnvelopeInternal();
            envelope.expandBy(margin);
            return toBox(envelope);
        };
    }

    /**
     * Picks columns from the two records of a join.
     */
    static SerializableFunction<Tuple2<Record, Record>, Record> flatten(String[] left, String[] right, String[] columns) {
        // Columns of the right record are numbered after those of the left one.
        final int numLeft = left.length;
        final int[] indexes = Arrays.stream(columns).mapToInt(column -> {
            final int index = Arrays.asList(left).indexOf(column);
            return index >= 0 ? index : numLeft + Arrays.asList(right).indexOf(column);
        }).toArray();
        return pair -> {
            final Object[] values = new Object[indexes.length];
            for (int i = 0; i < indexes.length; i++) {
                values[i] = indexes[i] < numLeft
                        ? pair.field0.getField(indexes[i])
                        : pair.field1.getField(indexes[i] - numLeft);
            }
            return new Record(values);
        };
    }

    /**
     * Keeps the records whose text column has the given value.
     */
    static SerializablePredicate<Record> hasText(int column, String value) {
        // Java reads text as Avro's Utf8, Spark and Postgres as String.
        return record -> value.equals(record.getString(column));
    }

    /**
     * Keeps the records whose numeric column is at most the given value.
     */
    static SerializablePredicate<Record> atMost(int column, double limit) {
        return record -> record.getDouble(column) <= limit;
    }

    /**
     * Sorts by a numeric column, then by up to two key columns.
     */
    static SerializableFunction<Record, SortKey> ascending(int column, int... keys) {
        return record -> new SortKey(record.getDouble(column), record, keys);
    }

    /**
     * Like {@link #ascending}, but with the largest values of the numeric column first.
     */
    static SerializableFunction<Record, SortKey> descending(int column, int... keys) {
        return record -> new SortKey(-record.getDouble(column), record, keys);
    }

    /**
     * {@link Record} cannot be a sort key: its {@code compareTo} fails unless it wraps a {@code Comparable[]}.
     */
    static final class SortKey implements Comparable<SortKey>, Serializable {

        private final double value;

        private final long[] keys;

        private SortKey(double value, Record record, int[] keyColumns) {
            this.value = value;
            this.keys = Arrays.stream(keyColumns).mapToLong(record::getLong).toArray();
        }

        @Override
        public int compareTo(SortKey that) {
            final int byValue = Double.compare(this.value, that.value);
            return byValue != 0 ? byValue : Arrays.compare(this.keys, that.keys);
        }
    }

    static SerializableFunction<Record, Long> key(int column) {
        return record -> record.getLong(column);
    }

    /**
     * Adds up all columns but the first two, which are a key and a name.
     */
    static SerializableBinaryOperator<Record> sum() {
        return (a, b) -> {
            final Object[] values = a.getValues().clone();
            for (int i = 2; i < values.length; i++) {
                values[i] = values[i] instanceof Long ? (Object) (a.getLong(i) + b.getLong(i)) : (Object) (a.getDouble(i) + b.getDouble(i));
            }
            return new Record(values);
        };
    }

    // ------------------------------------------------------------------------------------------------ Queries

    /**
     * Q1: turns {@code (trip, pickup time, pickup)} into {@code (trip, lon, lat, pickup time, distance)}, with the
     * distance in degrees to the given point.
     */
    static SerializableFunction<Record, Record> pickupWithDistanceTo(double lon, double lat) {
        return record -> {
            final Coordinate pickup = toJts(record.getField(2)).getCoordinate();
            return new Record(record.getField(0), pickup.x, pickup.y, toDateTime(record.getField(1)),
                    pickup.distance(new Coordinate(lon, lat)));
        };
    }

    /**
     * Q6, Q10: turns {@code (zone, name, pickup time, dropoff time, distance)} into
     * {@code (zone, name, 1, distance, seconds)}.
     */
    static SerializableFunction<Record, Record> tripOfZone() {
        return record -> new Record(record.getField(0), record.getString(1), 1L, toDouble(record.getField(4)),
                (double) Duration.between(toDateTime(record.getField(2)), toDateTime(record.getField(3))).toSeconds());
    }

    /**
     * Q6: turns the sums of {@link #tripOfZone()} into {@code (zone, name, trips, average distance, average seconds)}.
     */
    static SerializableFunction<Record, Record> averagesOfZone() {
        return record -> {
            final long trips = record.getLong(2);
            return new Record(record.getField(0), record.getField(1), trips, record.getDouble(3) / trips,
                    record.getDouble(4) / trips);
        };
    }

    /**
     * Q8: turns {@code (building, name, boundary, pickup)} into {@code (building, name, 1, distance)}.
     */
    static SerializableFunction<Record, Record> pickupNearBuilding() {
        return record -> new Record(record.getField(0), record.getString(1), 1L,
                toJts(record.getField(2)).distance(toJts(record.getField(3))));
    }

    /**
     * Q9: keeps each pair of {@code (building, boundary, other building, other boundary)} once.
     */
    static SerializablePredicate<Record> isOrderedPair() {
        return record -> record.getLong(0) < record.getLong(2);
    }

    /**
     * Q9: turns a pair into {@code (building, other building, area, other area, overlap, intersection over union)}.
     */
    static SerializableFunction<Record, Record> overlap() {
        return record -> {
            final Geometry building = toJts(record.getField(1)), other = toJts(record.getField(3));
            final double area = building.getArea(), otherArea = other.getArea();
            final double overlap = building.intersection(other).getArea();
            final double union = area + otherArea - overlap;
            return new Record(record.getField(0), record.getField(2), area, otherArea, overlap,
                    union == 0 ? 1d : overlap / union);
        };
    }

    // -------------------------------------------------------------------------------------------------- Values

    static WayangGeometry box(double minX, double minY, double maxX, double maxY) {
        return toBox(new Envelope(minX, maxX, minY, maxY));
    }

    private static WayangGeometry toBox(Envelope envelope) {
        return WayangGeometry.fromGeometry(new GeometryFactory().toGeometry(envelope));
    }

    /**
     * Converts a WKB value, which Java reads as {@link ByteBuffer}, Spark and Postgres as {@code byte[]}.
     */
    static WayangGeometry toGeometry(Object wkb) {
        if (wkb instanceof ByteBuffer) {
            final ByteBuffer buffer = ((ByteBuffer) wkb).duplicate();
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return WayangGeometry.fromWKB(bytes);
        }
        return WayangGeometry.fromWKB((byte[]) wkb);
    }

    private static Geometry toJts(Object wkb) {
        return toGeometry(wkb).getGeometry();
    }

    /**
     * Converts a timestamp without time zone, which Java and Postgres read as epoch milliseconds, Spark as
     * {@link LocalDateTime}.
     */
    private static LocalDateTime toDateTime(Object timestamp) {
        if (timestamp instanceof Long) {
            return LocalDateTime.ofInstant(Instant.ofEpochMilli((Long) timestamp), ZoneOffset.UTC);
        }
        return (LocalDateTime) timestamp;
    }

    /**
     * Converts a decimal, which Java reads as its unscaled value, Spark and Postgres as {@link BigDecimal}.
     */
    private static double toDouble(Object decimal) {
        return decimal instanceof Long
                ? BigDecimal.valueOf((Long) decimal, DECIMAL_SCALE).doubleValue()
                : ((BigDecimal) decimal).doubleValue();
    }
}
