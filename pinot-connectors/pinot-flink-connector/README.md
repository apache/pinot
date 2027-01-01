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
 - Table configs read from the controller have credentials redacted (`*****`), so a token stored in the table's batch
   config can't be used by the sink. Pass the token to the `PinotSink` constructor; the sink fails with a clear error if
   it finds a redacted token.

## Notes for backfilling upsert table
 - To correctly partition the output segments by the primary key, the Flink job *must* also include the partitionCustom operator with the same stream partition logic before the Sink operator
 - The parallelism of the job *must* be set the same as the number of partitions of the Pinot table(same as upstream), so that the sink in each task executor can generate the segment of same partitions.
 - The segment naming strategy is crucial for upsert table backfill with right segment assignmets and only UploadedRealtimeSegmentNameGenerator will be used even if any other segment name type is specified in BatchConfig.
 - It’s important to plan the resource usage to avoid capacity issues such as out of memory. In particular, Pinot sink has an in-memory buffer of records, and it flushes when the threshold is reached. Currently, the threshold on the number of records is supported via the config of `segmentFlushMaxNumRecords`. In the future, we could add other types of threshold such as the memory usage of the buffer.
