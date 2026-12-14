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
import org.apache.wayang.basic.function.ProjectionDescriptor;
import org.apache.wayang.basic.operators.CountOperator;
import org.apache.wayang.basic.operators.FilterOperator;
import org.apache.wayang.basic.operators.GlobalReduceOperator;
import org.apache.wayang.basic.operators.JoinOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.ParquetSource;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.SortOperator;
import org.apache.wayang.basic.operators.TextFileSource;
import org.apache.wayang.basic.operators.UnionAllOperator;
import org.apache.wayang.basic.types.RecordType;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.function.FunctionDescriptor.SerializableFunction;
import org.apache.wayang.core.function.PredicateDescriptor;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.util.ReflectionUtils;
import org.apache.wayang.java.Java;
import org.apache.wayang.postgres.Postgres;
import org.apache.wayang.postgres.operators.PostgresTableSource;
import org.apache.wayang.spark.Spark;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;

/**
 * The profiling pipelines S01-S16 of guides/cost-profiling.md, ending in a count instead of a table sink.
 * Two more cover Parquet input on Java and Spark: S17 reads a file, S18 the union of reading it twice.
 * <p>
 * Args: {@code <ignored> <S01..S16> <java|spark> <orders-file-url> <customers-file-url>} or
 * {@code <ignored> <S01..S16> postgres <orders-table> <customers-table> <host> <database>} or
 * {@code <ignored> <S17|S18> <java|spark> <orders-parquet-url>}.
 */
public class ProfilePipelines {

    private static final String[] ORDER_COLUMNS = {"order_id", "customer_id", "region", "amount", "bucket"};

    private static final int AMOUNT = 3;

    public static void main(String[] args) {
        System.out.println("Running Profile Pipelines Benchmark with args " + Arrays.toString(args));
        final String plan = args[1];
        final String platform = args[2];
        final String orders = args[3];
        final String customers = args.length > 4 ? args[4] : null;
        final boolean postgres = platform.equals("postgres");

        final Configuration configuration = new Configuration();
        final WayangContext wayangContext = new WayangContext(configuration).withPlugin(Java.basicPlugin());
        if (postgres) {
            configuration.setProperty("wayang.postgres.jdbc.url", "jdbc:postgresql://" + args[5] + ":5432/" + args[6]);
            configuration.setProperty("wayang.postgres.jdbc.user", "wayang_user");
            configuration.setProperty("wayang.postgres.jdbc.password", "wayang");
            wayangContext.withPlugin(Postgres.plugin());
        } else if (platform.equals("spark")) {
            wayangContext.withPlugin(Spark.basicPlugin());
        }
        final ProfilePipelines pipelines = new ProfilePipelines(
                postgres ? Postgres.platform() : platform.equals("spark") ? Spark.platform() : Java.platform(),
                postgres ? Java.platform() : null,
                orders, customers);

        final CountOperator<Record> count = pipelines.onFallback(new CountOperator<>(Record.class));
        pipelines.build(plan).connectTo(0, count, 0);
        final Collection<Long> result = new ArrayList<>();
        final LocalCallbackSink<Long> sink = LocalCallbackSink.createCollectingSink(result, Long.class);
        count.connectTo(0, sink, 0);

        wayangContext.execute("Benchmark profile " + plan + " " + platform, new WayangPlan(sink),
                ReflectionUtils.getDeclaringJar(ProfilePipelines.class));

        System.out.println("Profile Pipelines Result Size: " + result);
    }

    private final Platform platform;

    /** Runs the operators that Postgres cannot; null on Java and Spark. */
    private final Platform fallback;

    private final String orders;

    private final String customers;

    private ProfilePipelines(Platform platform, Platform fallback, String orders, String customers) {
        this.platform = platform;
        this.fallback = fallback;
        this.orders = orders;
        this.customers = customers;
    }

    private Operator build(String plan) {
        return switch (plan) {
            case "S01" -> this.orders();
            case "S02" -> this.then(this.orders(), this.filter());
            case "S03" -> this.then(this.orders(), this.projection());
            case "S04" -> this.then(this.then(this.orders(), this.filter()), this.projection());
            case "S05" -> this.then(this.orders(), this.globalReduce());
            case "S06" -> this.then(this.orders(), this.reduceBy(PipelineFunctions.BUCKET, Long.class, AMOUNT));
            case "S07" -> this.then(this.orders(), this.sort(AMOUNT));
            case "S08" -> this.then(this.join(this.orders()), this.map(PipelineFunctions.JOINED));
            case "S09" -> this.then(this.then(this.orders(), this.filter()), this.globalReduce());
            case "S10" -> this.then(this.then(this.orders(), this.filter()),
                    this.reduceBy(PipelineFunctions.BUCKET, Long.class, AMOUNT));
            case "S11" -> this.then(this.then(this.orders(), this.filter()), this.sort(AMOUNT));
            case "S12" -> this.then(this.then(this.orders(), this.projection()), this.sort(1));
            case "S13" -> this.then(this.then(this.then(this.orders(), this.filter()), this.projection()), this.sort(1));
            case "S14" -> this.then(this.join(this.then(this.orders(), this.filter())),
                    this.map(PipelineFunctions.JOINED));
            case "S15" -> this.then(this.then(this.join(this.orders()), this.map(PipelineFunctions.ORDER_TIER_AMOUNT)),
                    this.sort(2));
            case "S16" -> this.then(this.then(this.join(this.orders()), this.map(PipelineFunctions.TIER_AMOUNT)),
                    this.reduceBy(PipelineFunctions.TIER, String.class, 1));
            case "S17" -> this.parquetOrders();
            case "S18" -> this.union(this.parquetOrders(), this.parquetOrders());
            default -> throw new IllegalArgumentException("Unknown plan " + plan + ", expected S01..S18");
        };
    }

    private static Operator then(Operator upstream, Operator next) {
        upstream.connectTo(0, next, 0);
        return next;
    }

    private Operator orders() {
        return this.source(this.orders, ORDER_COLUMNS, PipelineFunctions.PARSE_ORDER);
    }

    private Operator parquetOrders() {
        if (this.fallback != null) {
            throw new IllegalArgumentException("Postgres cannot read Parquet files.");
        }
        return this.on(ParquetSource.create(this.orders, ORDER_COLUMNS));
    }

    private Operator union(Operator left, Operator right) {
        final UnionAllOperator<Record> union = this.on(new UnionAllOperator<>(Record.class));
        left.connectTo(0, union, 0);
        right.connectTo(0, union, 1);
        return union;
    }

    private Operator source(String input, String[] columns, SerializableFunction<String, Record> parse) {
        if (this.fallback != null) {
            return this.on(new PostgresTableSource(input, columns));
        }
        return then(this.onFallback(new TextFileSource(input)),
                this.onFallback(new MapOperator<>(parse, String.class, Record.class)));
    }

    private FilterOperator<Record> filter() {
        return this.on(new FilterOperator<>(new PredicateDescriptor<>(PipelineFunctions.IS_AMER, Record.class)
                .withSqlImplementation("region = 'AMER'")));
    }

    private MapOperator<Record, Record> projection() {
        return this.on(new MapOperator<>(
                ProjectionDescriptor.createForRecords(new RecordType(ORDER_COLUMNS), "order_id", "amount"),
                DataSetType.createDefault(Record.class), DataSetType.createDefault(Record.class)));
    }

    private GlobalReduceOperator<Record> globalReduce() {
        return this.on(new GlobalReduceOperator<>(
                new ReduceDescriptor<>(PipelineFunctions.sumAmountAt(AMOUNT), Record.class)
                        .withSqlImplementation("SUM(amount) AS total_amount"),
                DataSetType.createDefault(Record.class)));
    }

    private Operator join(Operator orders) {
        final JoinOperator<Record, Record, Long> join = this.on(new JoinOperator<>(
                new TransformationDescriptor<>(PipelineFunctions.ORDER_CUSTOMER_ID, Record.class, Long.class)
                        .withSqlImplementation(this.orders, "customer_id"),
                new TransformationDescriptor<>(PipelineFunctions.CUSTOMER_ID, Record.class, Long.class)
                        .withSqlImplementation(this.customers, "cust_id")));
        orders.connectTo(0, join, 0);
        this.source(this.customers, new String[]{"cust_id", "tier"}, PipelineFunctions.PARSE_CUSTOMER)
                .connectTo(0, join, 1);
        return join;
    }

    private <K> ReduceByOperator<Record, K> reduceBy(SerializableFunction<Record, K> key, Class<K> keyClass,
                                                     int amount) {
        return this.onFallback(new ReduceByOperator<>(
                new TransformationDescriptor<>(key, Record.class, keyClass),
                new ReduceDescriptor<>(PipelineFunctions.sumAmountAt(amount), Record.class)));
    }

    private SortOperator<Record, Double> sort(int amount) {
        return this.onFallback(new SortOperator<>(
                new TransformationDescriptor<>(PipelineFunctions.amountAt(amount), Record.class, Double.class)));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private MapOperator<Object, Record> map(SerializableFunction<Object, Record> function) {
        return this.onFallback(new MapOperator<>(
                new TransformationDescriptor<Object, Record>(function, (Class) Tuple2.class, Record.class),
                (DataSetType) DataSetType.createDefaultUnchecked(Tuple2.class), DataSetType.createDefault(Record.class)));
    }

    private <T extends Operator> T on(T operator) {
        operator.addTargetPlatform(this.platform);
        return operator;
    }

    private <T extends Operator> T onFallback(T operator) {
        operator.addTargetPlatform(this.fallback != null ? this.fallback : this.platform);
        return operator;
    }
}
