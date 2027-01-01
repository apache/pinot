/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.connector.flink.sink;

import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.typeutils.RowTypeInfo;
import org.apache.pinot.connector.flink.common.FlinkRowGenericRowConverter;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableConfigRedactionUtils;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.ingestion.batch.BatchConfigProperties;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotSinkAuthTest {
  // Dummy credentials: base64 of "user:pass"
  private static final String AUTH_TOKEN = "Basic dXNlcjpwYXNz";

  @Test
  public void testCreateAuthProviderWithExplicitToken() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").build();

    assertAuthHeader(PinotSink.createAuthProvider(tableConfig, AUTH_TOKEN), AUTH_TOKEN);
  }

  @Test
  public void testCreateAuthProviderExplicitTokenOverridesBatchConfigToken() {
    TableConfig tableConfig =
        tableConfigWithBatchConfig(Map.of(BatchConfigProperties.AUTH_TOKEN, "Basic b2xkOm9sZA=="));

    assertAuthHeader(PinotSink.createAuthProvider(tableConfig, AUTH_TOKEN), AUTH_TOKEN);
  }

  @Test
  public void testCreateAuthProviderFallsBackToBatchConfigToken() {
    TableConfig tableConfig = tableConfigWithBatchConfig(Map.of(BatchConfigProperties.AUTH_TOKEN, AUTH_TOKEN));

    assertAuthHeader(PinotSink.createAuthProvider(tableConfig, null), AUTH_TOKEN);
    assertAuthHeader(PinotSink.createAuthProvider(tableConfig, "  "), AUTH_TOKEN);
  }

  @Test
  public void testCreateAuthProviderRejectsRedactedBatchConfigToken() {
    TableConfig tableConfig = tableConfigWithBatchConfig(
        Map.of(BatchConfigProperties.AUTH_TOKEN, TableConfigRedactionUtils.REDACTION_MARKER));

    IllegalArgumentException e =
        expectThrows(IllegalArgumentException.class, () -> PinotSink.createAuthProvider(tableConfig, null));
    assertTrue(e.getMessage().contains("redacted"), e.getMessage());
    expectThrows(IllegalArgumentException.class, () -> PinotSink.createAuthProvider(tableConfig, "  "));
  }

  @Test
  public void testExplicitTokenOverridesRedactedBatchConfigToken() {
    TableConfig tableConfig = tableConfigWithBatchConfig(
        Map.of(BatchConfigProperties.AUTH_TOKEN, TableConfigRedactionUtils.REDACTION_MARKER));

    assertAuthHeader(PinotSink.createAuthProvider(tableConfig, AUTH_TOKEN), AUTH_TOKEN);
  }

  @Test
  public void testCreateAuthProviderWithoutIngestionConfig() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").build();

    assertNoAuthHeaders(PinotSink.createAuthProvider(tableConfig, null));
  }

  @Test
  public void testCreateAuthProviderWithoutBatchIngestionConfig() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable")
        .setIngestionConfig(new IngestionConfig())
        .build();

    assertNoAuthHeaders(PinotSink.createAuthProvider(tableConfig, null));
  }

  @Test
  public void testCreateAuthProviderWithoutToken() {
    TableConfig tableConfig = tableConfigWithBatchConfig(
        Map.of(BatchConfigProperties.PUSH_CONTROLLER_URI, "http://localhost:9000"));

    assertNoAuthHeaders(PinotSink.createAuthProvider(tableConfig, null));
  }

  @Test
  public void testCreateAuthProviderWithBlankToken() {
    TableConfig tableConfig = tableConfigWithBatchConfig(Map.of(BatchConfigProperties.AUTH_TOKEN, "  "));

    assertNoAuthHeaders(PinotSink.createAuthProvider(tableConfig, "  "));
  }

  @Test
  public void testConstructorWithAuthTokenDoesNotModifyCallerTableConfig() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").build();

    new PinotSink<>(createConverter(), tableConfig, createSchema(), "http://localhost:9000", AUTH_TOKEN);

    assertNull(tableConfig.getIngestionConfig());
    assertFalse(tableConfig.toJsonString().contains(AUTH_TOKEN));
  }

  @Test
  public void testConstructorWithAuthTokenDoesNotModifyCallerBatchConfig() {
    TableConfig tableConfig = tableConfigWithBatchConfig(Map.of("existing", "value"));

    new PinotSink<>(createConverter(), tableConfig, createSchema(), "http://localhost:9000", AUTH_TOKEN);

    assertEquals(tableConfig.getIngestionConfig().getBatchIngestionConfig().getBatchConfigMaps(),
        List.of(Map.of("existing", "value")));
    assertFalse(tableConfig.toJsonString().contains(AUTH_TOKEN));
  }

  private static void assertAuthHeader(AuthProvider authProvider, String expectedToken) {
    assertEquals(authProvider.getRequestHeaders(), Map.of("Authorization", expectedToken));
  }

  private static void assertNoAuthHeaders(AuthProvider authProvider) {
    assertTrue(authProvider.getRequestHeaders().isEmpty());
  }

  private static FlinkRowGenericRowConverter createConverter() {
    return new FlinkRowGenericRowConverter(
        new RowTypeInfo(new TypeInformation[]{Types.INT}, new String[]{"a"}));
  }

  private static Schema createSchema() {
    return new Schema.SchemaBuilder().setSchemaName("myTable")
        .addSingleValueDimension("a", FieldSpec.DataType.INT).build();
  }

  private static TableConfig tableConfigWithBatchConfig(Map<String, String> batchConfigMap) {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(List.of(batchConfigMap), "APPEND", "DAILY"));
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable")
        .setIngestionConfig(ingestionConfig)
        .build();
  }
}
