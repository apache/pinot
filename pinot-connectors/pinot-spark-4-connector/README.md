<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->
# Pinot Spark 4 Connector

Spark 4 datasource to read from and write to Apache Pinot.

Apache Spark 4.x publishes **Scala 2.13 artifacts only** and requires JDK 17+.
This connector recompiles the [Spark 3 connector](../pinot-spark-3-connector)
DataSourceV2 sources against `spark-sql_2.13` so the exact same read/write
behavior, pushdowns, and configuration are available on Spark 4 without
duplicating connector code. `pinot-spark-common` already builds for Scala 2.13
by default, so both connectors share the same common library.

## Requirements

- Apache Spark 4.1.x (Scala 2.13)
- **JDK 25+** — Spark 4 itself requires JDK 17+, but the published connector
  artifact (including bundled Pinot classes) emits JDK 25 bytecode, matching the
  project-wide `jdk.version` setting. The shaded jar cannot be loaded on a JDK
  older than 25.

## Building

Build the shaded connector jar (the default build registers the `pinot`
datasource through `META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`):

```
./mvnw -pl pinot-connectors/pinot-spark-4-connector -am install -DskipTests
./mvnw -pl pinot-connectors/pinot-spark-4-connector package -Pbuild-shaded-jar -DskipTests
```

The shaded jar is produced at
`pinot-connectors/pinot-spark-4-connector/target/pinot-spark-4-connector-<version>-shaded.jar`.

## Quick Start (read)

```scala
import org.apache.spark.sql.SparkSession

val spark: SparkSession = SparkSession
  .builder()
  .appName("spark-pinot-connector-test")
  .master("local")
  .getOrCreate()

import spark.implicits._

val data = spark.read
  .format("pinot")
  .option("table", "airlineStats")
  .option("tableType", "offline")
  .load()
  .filter($"DestStateName" === "Florida")

data.show(100)
```

## Quick Start (write)

```scala
import org.apache.spark.sql.SparkSession

val spark: SparkSession = SparkSession.builder()
  .appName("spark-pinot-connector-write")
  .master("local")
  .getOrCreate()

val df = spark.read... // any DataFrame matching the Pinot schema

df.write
  .format("pinot")
  .option("table", "myTable")
  .option("timeColumnName", "ts")
  .option("segmentNameFormat", "{partitionId}_{table}")
  .mode("append")
  .save()
```

## Configuration

Read, write, security (HTTPS/TLS, auth headers/tokens), Pinot Proxy, and gRPC
options are identical to the Spark 3 connector. See the
[Spark 3 configuration reference](../pinot-spark-3-connector/README.md) and the
shared [read model](../pinot-spark-3-connector/documentation/read_model.md) and
[write model](../pinot-spark-3-connector/documentation/write_model.md).

## Testing

The shared Spark 3 connector test suite is recompiled verbatim against Spark 4 in
this module. Run it with:

```
./mvnw -pl pinot-connectors/pinot-spark-4-connector test
```

## Implementation note

This module does not fork the DataSourceV2 implementation. It sets its
`sourceDirectory` / `testSourceDirectory` / resources to the
`pinot-spark-3-connector` module and depends on `spark-sql_2.13` (Spark 4,
provided), so the connector classes are compiled against the Spark 4 API while
the source tree stays single-sourced under `pinot-spark-3-connector`.