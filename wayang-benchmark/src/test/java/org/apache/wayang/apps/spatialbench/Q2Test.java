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

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.wayang.basic.data.Record;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.jts.io.WKBWriter;
import org.locationtech.jts.io.WKTReader;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Runs {@link Q2} on a small dataset with both table layouts: trips in one file, zones in two.
 */
class Q2Test {

    @TempDir
    File dataDir;

    @BeforeEach
    void writeTables() throws Exception {
        final Schema zone = SchemaBuilder.record("zone").fields()
                .requiredLong("z_zonekey").requiredString("z_name").requiredBytes("z_boundary").endRecord();
        write("zone/zone.1.parquet", zone, new Object[]{1L, "Gila County", wkb("POLYGON ((5 5, 6 5, 6 6, 5 6, 5 5))")});
        write("zone/zone.2.parquet", zone, new Object[]{2L, "Coconino County", wkb("POLYGON ((0 0, 2 0, 0 2, 0 0))")});

        final Schema trip = SchemaBuilder.record("trip").fields()
                .requiredLong("t_tripkey").requiredBytes("t_pickuploc").endRecord();
        write("trip.parquet", trip,
                new Object[]{1L, wkb("POINT (0.5 0.5)")},
                new Object[]{2L, wkb("POINT (1 1)")},       // on the boundary
                new Object[]{3L, wkb("POINT (1.9 1.9)")},   // only in the bounding box
                new Object[]{4L, wkb("POINT (5.5 5.5)")});  // in the other zone
    }

    @Test
    void countsTripsOnJava() {
        assertEquals(List.of(new Record(2L)), Q2.run(new SpatialBench("Q2", new String[]{"x", dataDir.getPath(), "java"})));
    }

    @Test
    void countsTripsOnSpark() {
        assertEquals(List.of(new Record(2L)), Q2.run(new SpatialBench("Q2", new String[]{"x", dataDir.getPath(), "spark"})));
    }

    private void write(String file, Schema schema, Object[]... rows) throws Exception {
        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter
                .<GenericRecord>builder(new Path(new File(dataDir, file).toURI())).withSchema(schema).build()) {
            for (Object[] row : rows) {
                final GenericRecord record = new GenericData.Record(schema);
                for (int i = 0; i < row.length; i++) {
                    record.put(i, row[i]);
                }
                writer.write(record);
            }
        }
    }

    private static ByteBuffer wkb(String wkt) throws Exception {
        return ByteBuffer.wrap(new WKBWriter().write(new WKTReader().read(wkt)));
    }
}
