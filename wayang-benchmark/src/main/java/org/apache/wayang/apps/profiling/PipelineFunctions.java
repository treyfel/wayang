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

package org.apache.wayang.apps.profiling;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.core.function.FunctionDescriptor.SerializableBinaryOperator;
import org.apache.wayang.core.function.FunctionDescriptor.SerializableFunction;
import org.apache.wayang.core.function.FunctionDescriptor.SerializablePredicate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * UDFs of {@link ProfilePipelines}, kept free of platform references so that Spark executors can deserialize them.
 */
public final class PipelineFunctions {

    public static final SerializableFunction<String, Record> PARSE_ORDER = line -> {
        final String[] f = line.split(",", -1);
        return new Record(Long.parseLong(f[0]), Long.parseLong(f[1]), f[2], Double.parseDouble(f[3]),
                Long.parseLong(f[4]));
    };

    public static final SerializableFunction<String, Record> PARSE_CUSTOMER = line -> {
        final String[] f = line.split(",", -1);
        return new Record(Long.parseLong(f[0]), f[1]);
    };

    public static final SerializablePredicate<Record> IS_AMER = r -> "AMER".equals(r.getField(2));

    public static final SerializableFunction<Record, Long> ORDER_CUSTOMER_ID = r -> r.getLong(1);

    public static final SerializableFunction<Record, Long> CUSTOMER_ID = r -> r.getLong(0);

    public static final SerializableFunction<Record, Long> BUCKET = r -> r.getLong(4);

    public static final SerializableFunction<Record, String> TIER = r -> r.getString(0);

    /** Takes a Java/Spark join's {@link Tuple2} or the flat {@link Record} of a Postgres join. */
    public static final SerializableFunction<Object, Record> JOINED = PipelineFunctions::joined;

    public static final SerializableFunction<Object, Record> ORDER_TIER_AMOUNT = o -> {
        final Record r = joined(o);
        return new Record(r.getField(0), r.getField(6), r.getField(3));
    };

    public static final SerializableFunction<Object, Record> TIER_AMOUNT = o -> {
        final Record r = joined(o);
        return new Record(r.getField(6), r.getField(3));
    };

    private PipelineFunctions() {
    }

    public static SerializableFunction<Record, Double> amountAt(final int index) {
        return r -> r.getDouble(index);
    }

    public static SerializableBinaryOperator<Record> sumAmountAt(final int index) {
        return (a, b) -> {
            final Record sum = a.copy();
            sum.setField(index, a.getDouble(index) + b.getDouble(index));
            return sum;
        };
    }

    private static Record joined(final Object o) {
        if (o instanceof Record) {
            return (Record) o;
        }
        final Tuple2<?, ?> t = (Tuple2<?, ?>) o;
        final List<Object> values = new ArrayList<>(Arrays.asList(((Record) t.field0).getValues()));
        values.addAll(Arrays.asList(((Record) t.field1).getValues()));
        return new Record(values);
    }
}
