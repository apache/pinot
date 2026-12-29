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
package org.apache.pinot.spi.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.google.common.base.Suppliers;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.pinot.spi.utils.JsonUtils;


public class ConfigUtils {
  private ConfigUtils() {
  }

  private static final Map<String, String> ENVIRONMENT_VARIABLES = System.getenv();

  /// Apply system properties and environment variables to any given BaseJsonConfig.
  /// Environment variables take precedence over system properties.
  /// Since the System properties are mutable, this method will read it at runtime.
  ///
  /// @return Config with both system properties and environment variables applied.
  public static <T extends BaseJsonConfig> T applyConfigWithEnvVariablesAndSystemProperties(T config) {
    return applyConfigWithEnvVariablesAndSystemProperties(getEnvVariablesAndSystemProperties(), config);
  }

  /// Returns a resolver for single strings that follows the same template and escaping rules. It returns the value the
  /// string has on this instance, followed by the default value of the template if that differs, because an instance
  /// without the variable uses the default. It reads the environment variables and system properties once, when it
  /// resolves its first template.
  public static Function<String, List<String>> newTemplateResolver() {
    Supplier<Map<String, String>> configValues = Suppliers.memoize(ConfigUtils::getEnvVariablesAndSystemProperties);
    return field -> {
      String value = resolveTemplate(configValues, field);
      String[] template = parseTemplate(field);
      return template == null || template.length == 1 || template[1].equals(value) ? List.of(value)
          : List.of(value, template[1]);
    };
  }

  private static Map<String, String> getEnvVariablesAndSystemProperties() {
    Map<String, String> combinedMap = new HashMap<>();
    // Add all system properties to the map
    System.getProperties().forEach((key, value) -> combinedMap.put(String.valueOf(key), String.valueOf(value)));
    // Add all environment variables to the map, potentially overwriting system properties
    combinedMap.putAll(ENVIRONMENT_VARIABLES);
    return combinedMap;
  }

  /// Apply a map of config to any given BaseJsonConfig with templates. Prefix a template with an additional '$'
  /// (for example, `$${name:value}`) to preserve it as a literal `${name:value}` for downstream processing.
  ///
  /// @return Config with the configs applied.
  public static <T extends BaseJsonConfig> T applyConfigWithEnvVariablesAndSystemProperties(
      Map<String, String> configValues, T configTemplate) {
    JsonNode jsonNode;
    try {
      jsonNode = applyConfigWithEnvVariablesAndSystemProperties(configValues, configTemplate.toJsonNode());
    } catch (RuntimeException e) {
      throw new RuntimeException(String
          .format("Unable to apply environment variables on json config class [%s].",
              configTemplate.getClass().getName()), e);
    }
    try {
      return (T) JsonUtils.jsonNodeToObject(jsonNode, configTemplate.getClass());
    } catch (IOException ignored) {
      throw new RuntimeException(String
          .format("Unable to read JsonConfig to class [%s] after applying environment variables.",
              configTemplate.getClass().getName()));
    }
  }

  private static JsonNode applyConfigWithEnvVariablesAndSystemProperties(Map<String, String> configValues,
      JsonNode jsonNode) {
    final JsonNodeType nodeType = jsonNode.getNodeType();
    switch (nodeType) {
      case OBJECT:
        if (!jsonNode.isEmpty()) {
          for (Map.Entry<String, JsonNode> next : jsonNode.properties()) {
            next.setValue(applyConfigWithEnvVariablesAndSystemProperties(configValues, next.getValue()));
          }
        }
        break;
      case ARRAY:
        if (jsonNode.isArray()) {
          ArrayNode arrayNode = (ArrayNode) jsonNode;
          for (int i = 0; i < arrayNode.size(); i++) {
            JsonNode arrayElement = arrayNode.get(i);
            arrayNode.set(i, applyConfigWithEnvVariablesAndSystemProperties(configValues, arrayElement));
          }
        }
        break;
      case STRING:
        return JsonNodeFactory.instance.textNode(resolveTemplate(() -> configValues, jsonNode.asText()));
      default:
        break;
    }
    return jsonNode;
  }

  private static String resolveTemplate(Supplier<Map<String, String>> configValues, String field) {
    if (field.startsWith("$${") && field.endsWith("}")) {
      return field.substring(1);
    }
    String[] envVarSplits = parseTemplate(field);
    if (envVarSplits == null) {
      return field;
    }
    String envVarKey = envVarSplits[0];
    String value = configValues.get().get(envVarKey);
    if (value != null) {
      return value;
    } else if (envVarSplits.length > 1) {
      return envVarSplits[1];
    }
    throw new RuntimeException("Missing environment Variable: " + envVarKey);
  }

  @Nullable
  private static String[] parseTemplate(String field) {
    return field.startsWith("${") && field.endsWith("}") ? field.substring(2, field.length() - 1).split(":", 2) : null;
  }
}
