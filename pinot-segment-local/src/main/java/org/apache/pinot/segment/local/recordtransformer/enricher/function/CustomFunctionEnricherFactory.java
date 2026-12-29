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
package org.apache.pinot.segment.local.recordtransformer.enricher.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.auto.service.AutoService;
import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.List;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.pinot.common.evaluator.FunctionEvaluatorFactory;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricher;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricherFactory;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricherValidationConfig;
import org.apache.pinot.spi.utils.JsonUtils;


@AutoService(RecordEnricherFactory.class)
public class CustomFunctionEnricherFactory implements RecordEnricherFactory {
  public static final String TYPE = "generateColumn";

  @Override
  public String getEnricherType() {
    return TYPE;
  }

  @Override
  public RecordEnricher createEnricher(JsonNode enricherProps)
      throws IOException {
    return new CustomFunctionEnricher(enricherProps);
  }

  @Override
  public void validateEnrichmentConfig(JsonNode enricherProps, RecordEnricherValidationConfig validationConfig) {
    CustomFunctionEnricherConfig config;
    try {
      config = JsonUtils.jsonNodeToObject(enricherProps, CustomFunctionEnricherConfig.class);
    } catch (IOException e) {
      throw new IllegalArgumentException("Failed to parse custom function enricher config", e);
    }
    if (validationConfig.isGroovyDisabled()) {
      rejectGroovy(config, List::of);
    }
  }

  /// Rejects Groovy and null functions, and validates nothing else. Properties without a function map pass, also when
  /// they can't be parsed, because no enricher can be created from them.
  public static void rejectGroovy(@Nullable JsonNode enricherProps,
      Function<String, List<String>> templateResolver) {
    if (enricherProps == null) {
      return;
    }
    CustomFunctionEnricherConfig config;
    try {
      config = JsonUtils.jsonNodeToObject(enricherProps, CustomFunctionEnricherConfig.class);
    } catch (IOException e) {
      return;
    }
    if (config != null && config.getFieldToFunctionMap() != null) {
      rejectGroovy(config, templateResolver);
    }
  }

  private static void rejectGroovy(CustomFunctionEnricherConfig config,
      Function<String, List<String>> templateResolver) {
    for (String function : config.getFieldToFunctionMap().values()) {
      Preconditions.checkArgument(function != null, "fieldToFunctionMap must not contain a null entry");
      Preconditions.checkArgument(
          templateResolver.apply(function).stream().noneMatch(FunctionEvaluatorFactory::isGroovyExpression),
          "Groovy expression is not allowed for enrichment");
    }
  }
}
