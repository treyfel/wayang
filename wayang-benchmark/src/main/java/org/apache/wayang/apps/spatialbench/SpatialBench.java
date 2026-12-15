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

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.wayang.api.DataQuantaBuilder;
import org.apache.wayang.api.JavaPlanBuilder;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.function.ProjectionDescriptor;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.api.spatial.SpatialPredicate;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.java.Java;
import org.apache.wayang.postgres.Postgres;
import org.apache.wayang.postgres.operators.PostgresTableSource;
import org.apache.wayang.spark.Spark;
import org.apache.wayang.spatial.Spatial;
import org.apache.wayang.spatial.data.WayangGeometry;
import org.locationtech.jts.geom.Geometry;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Runs the queries of <a href="https://github.com/apache/sedona-spatialbench">SpatialBench</a> on one platform.
 * <p>
 * Java and Spark read the Parquet files. Postgres reads tables with the same names and columns, evaluates the spatial
 * operator and the projection, and leaves the rest of the query to Java. All operators are pinned, so that every run
 * of a query on a platform measures the same plan.
 * <p>
 * Args of the queries: {@code <ignored> <data-dir> <java|spark>} or {@code <ignored> <ignored> postgres <host>
 * <database>}.
 */
final class SpatialBench {

    /**
     * The columns of each table in the order of the Parquet schema. {@code other_building} is a copy of
     * {@code building} with its own column names, because a self-join in SQL needs distinct ones.
     */
    private static final Map<String, List<String>> COLUMNS = Map.of(
            "trip", List.of("t_tripkey", "t_custkey", "t_driverkey", "t_vehiclekey", "t_pickuptime", "t_dropofftime",
                    "t_fare", "t_tip", "t_totalamount", "t_distance", "t_pickuploc", "t_dropoffloc"),
            "zone", List.of("z_zonekey", "z_gersid", "z_country", "z_region", "z_name", "z_subtype", "z_boundary"),
            "building", List.of("b_buildingkey", "b_name", "b_boundary"),
            "other_building", List.of("o_buildingkey", "o_name", "o_boundary"));

    private static final List<String> GEOMETRIES =
            List.of("t_pickuploc", "t_dropoffloc", "z_boundary", "b_boundary", "o_boundary");

    private static final List<String> TIMESTAMPS = List.of("t_pickuptime", "t_dropofftime");

    private final String query;

    private final String dataDir;

    private final boolean postgres;

    /** Runs the sources and the spatial operators. */
    private final Platform platform;

    /** Runs the UDFs, which Postgres cannot. */
    final Platform udfPlatform;

    private final WayangContext wayangContext;

    SpatialBench(String query, String[] args) {
        this.query = query;
        this.dataDir = args[1];
        this.postgres = args[2].equals("postgres");

        final Configuration configuration = new Configuration();
        this.wayangContext = new WayangContext(configuration)
                .withPlugin(Java.basicPlugin())
                .withPlugin(Spatial.plugin());
        switch (args[2]) {
            case "java" -> this.platform = Java.platform();
            case "spark" -> {
                this.platform = Spark.platform();
                this.wayangContext.withPlugin(Spark.basicPlugin());
            }
            case "postgres" -> {
                this.platform = Postgres.platform();
                configuration.setProperty("wayang.postgres.jdbc.url", "jdbc:postgresql://" + args[3] + ":5432/" + args[4]);
                configuration.setProperty("wayang.postgres.jdbc.user", "wayang_user");
                configuration.setProperty("wayang.postgres.jdbc.password", "wayang");
                this.wayangContext.withPlugin(Postgres.plugin());
            }
            default -> throw new IllegalArgumentException(
                    "Unknown platform " + args[2] + ", expected java, spark or postgres.");
        }
        this.udfPlatform = this.postgres ? Java.platform() : this.platform;
    }

    /**
     * Runs a query and prints its time and result. The columns of the result are those of the reference answers.
     */
    static void run(String query, String[] args, Function<SpatialBench, List<Record>> implementation) {
        System.out.println("Running SpatialBench " + query + " with args " + Arrays.toString(args));
        final long start = System.currentTimeMillis();
        final List<Record> result = implementation.apply(new SpatialBench(query, args));
        System.out.println("SpatialBench " + query + " time (ms): " + (System.currentTimeMillis() - start));
        System.out.println("SpatialBench " + query + " Result Size: [" + result.size() + "]");
        result.forEach(row -> System.out.println("Row: " + String.join("|",
                Arrays.stream(row.getValues()).map(String::valueOf).toList())));
    }

    /**
     * Reads the columns of the rows whose geometry intersects an area.
     */
    DataQuantaBuilder<?, Record> filter(Side side, WayangGeometry area, String... columns) {
        final JavaPlanBuilder plan = this.newPlan("filter");
        if (this.postgres) {
            return this.select(this.table(plan, side.intersecting(area)), Record.class, columns);
        }
        return this.parquet(plan, side.table, columns)
                .spatialFilter(SpatialBenchFunctions.geometry(indexOf(side.key, columns)), SpatialPredicate.INTERSECTS, area)
                .withTargetPlatform(this.platform);
    }

    /**
     * Reads the columns of the rows whose text column has the given value.
     */
    DataQuantaBuilder<?, Record> lookup(String table, String column, String value, String... columns) {
        final JavaPlanBuilder plan = this.newPlan("lookup");
        if (this.postgres) {
            final int index = COLUMNS.get(table).indexOf(column);
            return this.select(this.table(plan, on(table, null))
                    .filter(SpatialBenchFunctions.hasText(index, value))
                    .withSqlUdf(column + " = '" + value + "'")
                    .withTargetPlatform(this.platform), Record.class, columns);
        }
        return this.parquet(plan, table, columns)
                .filter(SpatialBenchFunctions.hasText(indexOf(column, columns), value))
                .withTargetPlatform(this.platform);
    }

    /**
     * Joins two tables with a spatial predicate and returns the given columns of both as flat records.
     */
    DataQuantaBuilder<?, Record> join(Side left, SpatialPredicate predicate, Side right, String... columns) {
        final JavaPlanBuilder plan = this.newPlan("join");
        if (this.postgres) {
            // A Postgres stage only picks up the filters of the left input.
            if (right.area != null) {
                return this.join(plan, right, converse(predicate), left, columns);
            }
            return this.join(plan, left, predicate, right, columns);
        }
        final String[] leftColumns = columnsToRead(left, columns);
        final String[] rightColumns = columnsToRead(right, columns);
        return this.filtered(this.parquet(plan, left.table, leftColumns), left, leftColumns)
                .spatialJoin(
                        SpatialBenchFunctions.expandedGeometry(indexOf(left.key, leftColumns), left.margin),
                        this.filtered(this.parquet(plan, right.table, rightColumns), right, rightColumns),
                        SpatialBenchFunctions.expandedGeometry(indexOf(right.key, rightColumns), right.margin),
                        predicate)
                .withTargetPlatform(this.platform)
                .map(SpatialBenchFunctions.flatten(leftColumns, rightColumns, columns))
                .withTargetPlatform(this.platform);
    }

    private DataQuantaBuilder<?, Record> join(JavaPlanBuilder plan, Side left, SpatialPredicate predicate, Side right,
                                              String... columns) {
        return this.select(this.table(plan, left)
                .spatialJoin(
                        SpatialBenchFunctions.geometry(COLUMNS.get(left.table).indexOf(left.key)),
                        this.table(plan, right),
                        SpatialBenchFunctions.geometry(COLUMNS.get(right.table).indexOf(right.key)),
                        predicate)
                .withSqlGeometryColumns(left.table, left.sqlKey(), right.table, right.sqlKey())
                .withTargetPlatform(this.platform), Tuple2.class, columns);
    }

    private JavaPlanBuilder newPlan(String step) {
        return new JavaPlanBuilder(this.wayangContext)
                .withJobName("SpatialBench " + this.query + " " + step)
                .withUdfJarOf(SpatialBench.class)
                .withUdfJarOf(WayangGeometry.class)
                .withUdfJarOf(Geometry.class);
    }

    private DataQuantaBuilder<?, Record> filtered(DataQuantaBuilder<?, Record> rows, Side side, String[] columns) {
        return side.area == null ? rows : rows
                .spatialFilter(SpatialBenchFunctions.geometry(indexOf(side.key, columns)), SpatialPredicate.INTERSECTS,
                        side.area)
                .withTargetPlatform(this.platform);
    }

    // ------------------------------------------------------------------------------------------------ Postgres

    /**
     * Reads a table, filtered by the side's area if it has one. Its rows have all columns until {@link #select}.
     */
    private DataQuantaBuilder<?, Record> table(JavaPlanBuilder plan, Side side) {
        // Chaining withTargetPlatform does not compile here: Scala infers Nothing as the type that it returns.
        final DataQuantaBuilder<?, Record> rows = plan
                .readTable(new PostgresTableSource(side.table, COLUMNS.get(side.table).toArray(String[]::new)));
        rows.withTargetPlatform(this.platform);
        return side.area == null ? rows : rows
                .spatialFilter(SpatialBenchFunctions.geometry(COLUMNS.get(side.table).indexOf(side.key)),
                        SpatialPredicate.INTERSECTS, side.area, side.key)
                .withTargetPlatform(this.platform);
    }

    /**
     * Ends the part of a plan that runs as a single SQL query.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private DataQuantaBuilder<?, Record> select(DataQuantaBuilder<?, ?> rows, Class<?> rowClass, String... columns) {
        final String[] expressions = Arrays.stream(columns)
                .map(SpatialBench::toSql)
                .toArray(String[]::new);
        final MapOperator projection = new MapOperator(
                new ProjectionDescriptor(rowClass, Record.class, expressions),
                DataSetType.createDefaultUnchecked(rowClass), DataSetType.createDefault(Record.class));
        projection.addTargetPlatform(this.platform);
        return rows.<Record>customOperator(projection);
    }

    private static String toSql(String column) {
        if (GEOMETRIES.contains(column)) {
            return "ST_AsBinary(" + column + ")";
        }
        if (TIMESTAMPS.contains(column)) {
            // Epoch milliseconds: JDBC would convert through the local time zone, which shifts times that do not
            // exist there because of daylight saving.
            return "(extract(epoch from " + column + ") * 1000)::bigint";
        }
        return column;
    }

    private static SpatialPredicate converse(SpatialPredicate predicate) {
        return switch (predicate) {
            case WITHIN -> SpatialPredicate.CONTAINS;
            case CONTAINS -> SpatialPredicate.WITHIN;
            default -> predicate;
        };
    }

    // ------------------------------------------------------------------------------------------------- Parquet

    /**
     * Reads columns of a table. Wayang's Parquet source takes a single file, so a table in several files becomes a
     * union.
     */
    private DataQuantaBuilder<?, Record> parquet(JavaPlanBuilder plan, String table, String... columns) {
        final boolean isCopy = table.equals("other_building");
        final String[] fileColumns = isCopy
                ? Arrays.stream(columns).map(column -> column.replaceFirst("^o_", "b_")).toArray(String[]::new)
                : columns;
        DataQuantaBuilder<?, Record> result = null;
        for (String file : files(this.dataDir, isCopy ? "building" : table)) {
            final DataQuantaBuilder<?, Record> part =
                    plan.readParquet(file, fileColumns).withTargetPlatform(this.platform);
            result = result == null ? part : result.union(part).withTargetPlatform(this.platform);
        }
        return result;
    }

    /**
     * Finds the files of a table: {@code <table>.parquet} as written by the SpatialBench CLI, or
     * {@code <table>/*.parquet} as published on Hugging Face.
     */
    private static List<String> files(String dataDir, String table) {
        final Path single = new Path(dataDir, table + ".parquet");
        final Path folder = new Path(dataDir, table);
        try {
            final FileSystem fileSystem = single.getFileSystem(new org.apache.hadoop.conf.Configuration());
            if (fileSystem.exists(single)) {
                return List.of(fileSystem.makeQualified(single).toString());
            }
            final FileStatus[] parts = fileSystem.globStatus(new Path(folder, "*.parquet"));
            if (parts == null || parts.length == 0) {
                throw new WayangException("Found neither " + single + " nor Parquet files in " + folder + ".");
            }
            return Arrays.stream(parts).map(part -> part.getPath().toString()).sorted().toList();
        } catch (IOException e) {
            throw new WayangException("Could not list the files of table " + table + " in " + dataDir + ".", e);
        }
    }

    /**
     * The side's key and those of the given columns that belong to its table, in the order of the Parquet schema,
     * which the Java source returns them in.
     */
    private static String[] columnsToRead(Side side, String... columns) {
        final Collection<String> wanted = Arrays.asList(columns);
        return COLUMNS.get(side.table).stream()
                .filter(column -> column.equals(side.key) || wanted.contains(column))
                .toArray(String[]::new);
    }

    private static int indexOf(String column, String... columns) {
        return Arrays.asList(columns).indexOf(column);
    }

    /**
     * One input of a spatial operator.
     */
    static Side on(String table, String geometryColumn) {
        return new Side(table, geometryColumn, 0, null);
    }

    static final class Side {

        private final String table;

        private final String key;

        private final double margin;

        private final WayangGeometry area;

        private Side(String table, String key, double margin, WayangGeometry area) {
            this.table = table;
            this.key = key;
            this.margin = margin;
            this.area = area;
        }

        /**
         * Joins on the geometry's bounding box, enlarged on all sides. In Postgres, it is the column
         * {@code <key>_near}, which the load script creates with the margin of {@link Q8}.
         */
        Side expandedBy(double margin) {
            return new Side(this.table, this.key, margin, this.area);
        }

        /**
         * Keeps only the rows whose geometry intersects an area.
         */
        Side intersecting(WayangGeometry area) {
            return new Side(this.table, this.key, this.margin, area);
        }

        private String sqlKey() {
            return this.margin == 0 ? this.key : this.key + "_near";
        }
    }
}
