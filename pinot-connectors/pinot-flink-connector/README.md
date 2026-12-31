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
# Flink-Pinot Connector

Flink connector to write data to Pinot directly. This is useful for backfilling or bootstrapping tables,
including the upsert tables. You can read more about the motivation and design in this [design proposal](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=177045634).

## Quick Start for offline table backfill
```java
// Set up flink env and data source
StreamExecutionEnvironment execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
execEnv.setParallelism(2); // optional
DataStream<Row> srcDs = execEnv.fromData(data, TEST_TYPE_INFO);

// Create a PinotAdminClient to fetch Pinot schema and table config
String controllerUrl = "http://localhost:9000";
URI controllerUri = URI.create(controllerUrl);
String controllerAddress = controllerUri.getAuthority();
String controllerPath = controllerUri.getPath();
if (controllerPath != null && !controllerPath.isEmpty() && !"/".equals(controllerPath)) {
  controllerAddress += controllerPath.endsWith("/") ? controllerPath.substring(0, controllerPath.length() - 1)
      : controllerPath;
}
Properties properties = new Properties();
properties.setProperty(PinotAdminTransport.ADMIN_TRANSPORT_SCHEME, controllerUri.getScheme());

try (PinotAdminClient client = new PinotAdminClient(controllerAddress, properties)) {
  // fetch Pinot schema
  Schema schema = client.getSchemaClient().getSchemaObject("starbucksStores");
  // fetch Pinot table config
  TableConfig tableConfig =
      client.getTableClient().getTableConfigObjectForType("starbucksStores", TableType.OFFLINE);
  // create Flink Pinot Sink
  srcDs.sinkTo(new PinotSink<>(new FlinkRowGenericRowConverter(TEST_TYPE_INFO), tableConfig, schema,
      controllerUrl));
}
execEnv.execute();
```

## Quick start for realtime(upsert) table backfill
```java
// Set up flink env and data source
StreamExecutionEnvironment execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
execEnv.setParallelism(2); // mandatory for upsert tables
DataStream<Row> srcDs = execEnv.fromData(data, TEST_TYPE_INFO);

// Create a PinotAdminClient to fetch Pinot schema and table config
String controllerUrl = "http://localhost:9000";
URI controllerUri = URI.create(controllerUrl);
String controllerAddress = controllerUri.getAuthority();
String controllerPath = controllerUri.getPath();
if (controllerPath != null && !controllerPath.isEmpty() && !"/".equals(controllerPath)) {
  controllerAddress += controllerPath.endsWith("/") ? controllerPath.substring(0, controllerPath.length() - 1)
      : controllerPath;
}
Properties properties = new Properties();
properties.setProperty(PinotAdminTransport.ADMIN_TRANSPORT_SCHEME, controllerUri.getScheme());

try (PinotAdminClient client = new PinotAdminClient(controllerAddress, properties)) {
  // fetch Pinot schema
  Schema schema = client.getSchemaClient().getSchemaObject("starbucksStores");
  // fetch Pinot table config
  TableConfig tableConfig =
      client.getTableClient().getTableConfigObjectForType("starbucksStores", TableType.REALTIME);

  // create Flink Pinot Sink (partition it same as the realtime stream(e.g. kafka) in case of upsert tables)
  srcDs.partitionCustom((Partitioner<Integer>) (key, partitions) -> key % partitions, r -> (Integer) r.getField("primaryKey"))
      .sinkTo(new PinotSink<>(new FlinkRowGenericRowConverter(TEST_TYPE_INFO), tableConfig, schema,
          controllerUrl));
}
execEnv.execute();

```

For more examples, please see `src/main/java/org/apache/pinot/connector/flink/FlinkQuickStart.java`

## Authentication
If the controller has authentication enabled, pass the auth headers to the `PinotAdminClient` and the token to
`PinotSink`. The sink sends the token as the `Authorization` header when uploading segments.
```java
String authToken = "Basic <base64(user:password)>";
try (PinotAdminClient client =
    new PinotAdminClient(controllerAddress, properties, Map.of("Authorization", authToken))) {
  Schema schema = client.getSchemaClient().getSchemaObject("starbucksStores");
  TableConfig tableConfig =
      client.getTableClient().getTableConfigObjectForType("starbucksStores", TableType.OFFLINE);
  srcDs.sinkTo(new PinotSink<>(new FlinkRowGenericRowConverter(TEST_TYPE_INFO), tableConfig, schema,
      controllerUrl, authToken));
}
```
 - The token can be `Basic <base64(user:password)>` or `Bearer <token>`.
 - The sink keeps the token separate from the table config, and the `tableConfig` you pass in is not modified. Do not
   save the token in the table config stored in the controller: that config is kept in ZooKeeper and returned by the
   table APIs.
 - The full constructor also takes an `authToken`, so authentication can be combined with custom flush, executor and
   segment naming settings.
 - Like any credential passed to a Flink job, the token is part of the serialized job graph sent to the task managers.
 - Only static tokens are supported for segment upload.

## Notes for backfilling upsert table
 - To correctly partition the output segments by the primary key, the Flink job *must* also include the partitionCustom operator with the same stream partition logic before the Sink operator
 - The parallelism of the job *must* be set the same as the number of partitions of the Pinot table(same as upstream), so that the sink in each task executor can generate the segment of same partitions.
 - The segment naming strategy is crucial for upsert table backfill with right segment assignments and only UploadedRealtimeSegmentNameGenerator will be used even if any other segment name type is specified in BatchConfig.
 - It’s important to plan the resource usage to avoid capacity issues such as running out of local disk. Each sink subtask buffers records in a local file and builds a segment when `segmentFlushMaxNumRecords` is reached, so both the buffer and the built segment need room on the task manager's disk (see [How the sink writes segments](#how-the-sink-writes-segments)).

## How the sink writes segments
 - Each sink subtask appends incoming records to an Avro buffer file under `java.io.tmpdir`
   (`segment_writer_staging_<table>_<subtask>_<timestamp>/buffer_dir/buffer_file`). Records are not held in memory.
 - When `segmentFlushMaxNumRecords` records are buffered (default 500000), on every checkpoint, and at end of input,
   the subtask builds a segment from the buffer, writes it as a `.tar.gz` and uploads it to the controller on a
   background thread pool (`executorPoolSize` threads, default 5).
 - The constructors that take a `controllerBaseUrl` set `push.controllerUri` to that URL and `outputDirURI` to
   `/tmp/pinotoutput`, overriding any values in the table's batch config. Segment tar files are written to that local
   directory before upload. With the constructors that don't take a `controllerBaseUrl`, both must already be set in
   the table's batch config.
 - Delivery is at-least-once. On a checkpoint the sink waits for all pending uploads, but if the job fails and restarts,
   records after the last completed checkpoint are replayed and can end up in new segments. For non-upsert tables this
   can mean duplicate rows; upsert tables deduplicate them by primary key.
 - `PinotSinkFunction` is a deprecated alias kept for source compatibility. Flink 2.x removed the `SinkFunction` API, so
   use `PinotSink` with `DataStream#sinkTo(Sink)`.
