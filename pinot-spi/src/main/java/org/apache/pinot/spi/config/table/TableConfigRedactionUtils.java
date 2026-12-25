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
package org.apache.pinot.spi.config.table;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.io.IOException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.JsonUtils;


/// Produces the display-safe form of a table config and merges that form back into the stored config on update.
///
/// Redaction is recursive so plugin-owned stream, batch, filesystem, decoder, provider, task, and custom property maps
/// receive the same treatment as first-class table config fields. Literal values under credential-bearing keys are
/// masked, as are JAAS/connection-string assignments and credentials embedded in URI user-info or query parameters.
/// Whole-value environment and system-property placeholders keep their variable name and are never resolved by this
/// class; a placeholder default is redacted like a literal value because it is the effective value whenever the
/// variable is unset.
///
/// Credential-bearing keys are recognized by a deny-list of suffixes on the normalized property name (see
/// `isSensitiveKey`). The policy is not fail-closed: a property whose name matches no listed suffix is displayed
/// unless its value has a recognized credential shape (URI user-info or query credential, `key=value` assignment, or
/// JSON with credential-bearing keys). A new credential property must use a recognized suffix or be added to the
/// list.
///
/// The redaction marker is reserved in credential-bearing positions. During an update, an unchanged marker restores
/// the corresponding value from the unresolved stored config. Standalone property maps with markers must retain
/// their non-credential values, because plugin properties may redirect the credentials. A marker-bearing array
/// element must match its redacted stored form. For a table tier, `segmentAge` may change while all other fields
/// must match. An unchanged array preserves its order, and a moved element must match exactly one stored element.
///
/// Grant table configuration updates only to editors trusted with the table's ingestion credentials. An editor can
/// change the settings that control how connectors use credentials supplied by environment variables, files, or
/// external providers, even when those credentials do not appear in a table configuration response.
///
/// This class is stateless and thread-safe.
public final class TableConfigRedactionUtils {
  public static final String REDACTION_MARKER = "*****";

  // These map keys name columns, field prefixes, expressions or tiers. Values are still inspected for credentials.
  private static final JsonPointer EXPRESSION_OVERRIDES = JsonPointer.compile("/query/expressionOverrideMap");
  private static final JsonPointer FILTER_CONFIG = JsonPointer.compile("/ingestionConfig/filterConfig");
  private static final JsonPointer TRANSFORM_CONFIGS = JsonPointer.compile("/ingestionConfig/transformConfigs");
  private static final JsonPointer POST_PARTIAL_UPSERT_TRANSFORMS =
      JsonPointer.compile("/upsertConfig/postPartialUpsertTransformConfigs");
  private static final JsonPointer ENRICHMENT_CONFIGS = JsonPointer.compile("/ingestionConfig/enrichmentConfigs");
  private static final JsonPointer ENRICHMENT_FUNCTIONS = JsonPointer.compile("/properties/fieldToFunctionMap");
  private static final JsonPointer MATERIALIZED_VIEW_TASK =
      JsonPointer.compile("/task/taskTypeConfigsMap/" + MaterializedViewTask.TASK_TYPE);
  private static final List<JsonPointer> INDEXING_COLUMN_MAPS = List.of(
      JsonPointer.compile("/bloomFilterConfigs"),
      JsonPointer.compile("/jsonIndexConfigs"),
      JsonPointer.compile("/segmentPartitionConfig/columnPartitionMap"),
      JsonPointer.compile("/noDictionaryConfig"),
      JsonPointer.compile("/multiColumnTextIndexConfig/perColumnProperties"));
  private static final List<JsonPointer> SEMANTIC_KEY_MAPS = List.of(
      JsonPointer.compile("/" + TableConfig.INSTANCE_ASSIGNMENT_CONFIG_MAP_KEY),
      JsonPointer.compile("/" + TableConfig.SEGMENT_ASSIGNMENT_CONFIG_MAP_KEY),
      JsonPointer.compile("/upsertConfig/partialUpsertStrategies"),
      EXPRESSION_OVERRIDES,
      JsonPointer.compile("/ingestionConfig/complexTypeConfig/prefixesToRename"),
      JsonPointer.compile("/ingestionConfig/schemaConformingTransformerConfig/columnNameToJsonKeyPathMap"));

  private static final Pattern URI_REFERENCE_PATTERN = Pattern.compile("(?i)(?:[a-z][a-z0-9+.-]*:)?//");
  // These filesystem schemes place a container name in the authority before the storage account.
  private static final String AZURE_CONTAINER_AND_ACCOUNT =
      "(?=[a-z0-9-]{3,63}@)[a-z0-9]++(?:-[a-z0-9]++)*+@(?i:[a-z0-9]{3,24})";
  private static final Pattern AZURE_CONTAINER_AUTHORITY_PATTERN = Pattern.compile(
      "(?:(?i:abfss?://)" + AZURE_CONTAINER_AND_ACCOUNT + "(?i:\\.dfs)"
          + "|(?i:wasbs?://)" + AZURE_CONTAINER_AND_ACCOUNT + "(?i:\\.blob))"
          + "(?i:\\.core\\.(?:windows\\.net|usgovcloudapi\\.net|chinacloudapi\\.cn))");
  private static final String ASSIGNMENT_KEY_CHAR = "[a-z0-9._-]";
  // Try each key-character run once. Within it, keep the first letter at a word boundary as the key start.
  private static final Pattern CREDENTIAL_ASSIGNMENT_PATTERN = Pattern.compile(
      "(?i)((?<!" + ASSIGNMENT_KEY_CHAR + ")(?:(?!\\b[a-z])" + ASSIGNMENT_KEY_CHAR + ")*+"
          + "([a-z]" + ASSIGNMENT_KEY_CHAR + "*+)\\s*+=\\s*)"
          + "(\\\"(?:\\\\.|[^\\\"\\\\]++)*+\\\"|'(?:\\\\.|[^'\\\\]++)*+'|"
          + "\\\"(?:\\\\.|[^\\\"\\\\]++)*+(?=;|\\r|\\n|$)|"
          + "'(?:\\\\.|[^'\\\\]++)*+(?=;|\\r|\\n|$)|"
          + "(?:(?![&,][a-z]" + ASSIGNMENT_KEY_CHAR + "*+\\s*+=)"
          + "(?!(?<!\\s)\\s++[a-z]" + ASSIGNMENT_KEY_CHAR + "*+\\s*+=(?!=))"
          + "[^;\\r\\n'\"])++)");
  // Consume an unfinished literal to the end of its expression so matching cannot restart inside it.
  private static final Pattern SQL_EXPRESSION_LITERAL_PATTERN = Pattern.compile(
      "'(?<single>(?:''|[^']++)*+)(?:'|\\z)|\"(?<double>(?:\"\"|[^\"]++)*+)(?:\"|\\z)");
  private static final String GROOVY_SCRIPT_OPEN = "Groovy({";
  private static final String GROOVY_LITERAL_PATTERN =
      "'(?<single>(?:\\\\(?:[\\s\\S]|\\z)|[^'\\\\]++)*+)(?:'|\\z)"
          + "|\"(?<double>(?:\\\\(?:[\\s\\S]|\\z)|[^\"\\\\]++)*+)(?:\"|\\z)";
  private static final Pattern GROOVY_ASSIGNMENT_VALUE_PATTERN =
      Pattern.compile(GROOVY_LITERAL_PATTERN + "|[^\\s;(){}\\[\\],'\"]++");
  private static final Pattern GROOVY_SCRIPT_TOKEN_PATTERN = Pattern.compile(GROOVY_LITERAL_PATTERN
      + "|(?<![\\w$])(?<key>[a-zA-Z_$][\\w$]*+)\\s*+=(?!=|~)\\s*+");
  private static final Pattern GROOVY_INPUT_REFERENCE_PATTERN = Pattern.compile("([a-zA-Z_$][\\w$]*+)\\s*+(?=;|\\z)");
  private static final Pattern NON_ALPHANUMERIC_PATTERN = Pattern.compile("[^a-z0-9]");
  private static final Pattern JAAS_MODULE_PATTERN = Pattern.compile(
      "(?i)(?<![a-z0-9_.$-])[0-9.-]*+([a-z_$][a-z0-9_.$-]*+)\\s++"
          + "(?:required|requisite|sufficient|optional)\\b");

  private TableConfigRedactionUtils() {
  }

  /// Returns a deep-copied table config with displayable credentials replaced by [#REDACTION_MARKER].
  public static TableConfig redact(TableConfig tableConfig) {
    return redact(tableConfig, true);
  }

  /// Redacts a config for clients that may execute its expressions.
  /// @throws RedactedExpressionException if an expression needs masking or already contains a credential marker
  public static TableConfig redactForLegacyRead(TableConfig tableConfig) {
    return redact(tableConfig, false);
  }

  private static TableConfig redact(TableConfig tableConfig, boolean allowRedactedExpressions) {
    Objects.requireNonNull(tableConfig, "tableConfig must not be null");
    JsonNode redacted = redactNode(tableConfigTree(tableConfig), null, false, allowRedactedExpressions);
    return toTableConfig(redacted, "Unable to create redacted table config");
  }

  /// Redacts credential-bearing assignments and URI components from an arbitrary display string.
  ///
  /// This is the same leaf-value policy used by [#redact(TableConfig)]. Whole placeholders and ordinary text are
  /// preserved. JSON-encoded object and array values are traversed recursively so plugin option blobs receive the
  /// same key policy as native property maps.
  public static String redactStructuredText(String value) {
    Objects.requireNonNull(value, "value must not be null");
    if (isPlaceholder(value)) {
      return redactPlaceholder(value, false);
    }
    return redactStructuredCredentials(value);
  }

  /// Returns the placeholder with its default replaced by [#REDACTION_MARKER], or the value unchanged when it is not
  /// a `${VAR:default}` placeholder. The default is the effective value whenever the variable is unset, so a
  /// credential-bearing field must not display it.
  public static String maskPlaceholderDefault(String value) {
    Objects.requireNonNull(value, "value must not be null");
    return isPlaceholder(value) ? redactPlaceholder(value, true) : value;
  }

  /// Returns a copy of a flat property map with the display policy of [#redact(TableConfig)] applied to each value:
  /// values under credential-bearing keys are masked and other values have embedded credentials redacted. Use it for
  /// representations derived from table configs, such as minion task configs, which copy filesystem properties and
  /// auth tokens out of the table config.
  public static Map<String, String> redactProperties(Map<String, String> properties) {
    Objects.requireNonNull(properties, "properties must not be null");
    Map<String, String> redacted = new LinkedHashMap<>();
    for (Map.Entry<String, String> property : properties.entrySet()) {
      String value = property.getValue();
      redacted.put(property.getKey(), value != null ? redactText(property.getKey(), value, false) : null);
    }
    return redacted;
  }

  /// Returns whether a property name is classified as credential-bearing by the shared display policy.
  public static boolean isSensitivePropertyName(String propertyName) {
    return propertyName != null && isSensitiveKey(propertyName);
  }

  /// Returns whether a property value contains a credential marker produced by the display policy.
  public static boolean isRedactedProperty(@Nullable String propertyName, @Nullable String value) {
    if (value == null) {
      return false;
    }
    if (isPlaceholder(value)) {
      return isMaskedPlaceholder(value);
    }
    return isSensitiveKey(propertyName) && REDACTION_MARKER.equals(value) || containsCredentialMarker(value);
  }

  /// Returns whether the whole value is an unresolved environment or system-property placeholder.
  public static boolean isUnresolvedPlaceholder(String value) {
    return value != null && isPlaceholder(value);
  }

  /// Internal controller guard that rejects redaction markers in table configurations submitted for persistence.
  ///
  /// @throws UnresolvedCredentialException if a credential is still represented by a marker
  public static void rejectRedactedValues(TableConfig tableConfig) {
    Objects.requireNonNull(tableConfig, "tableConfig must not be null");
    if (containsRestorableMarker(tableConfigTree(tableConfig), null, false)) {
      throw new UnresolvedCredentialException();
    }
  }

  /// Returns a deep-copied submitted config with unchanged redaction markers restored from the unresolved stored
  /// config. New literal values are retained as intentional credential replacements.
  ///
  /// @throws UnresolvedCredentialException if a marker has no unambiguous stored credential to restore
  public static TableConfig restoreRedactedValues(TableConfig submitted, @Nullable TableConfig stored) {
    Objects.requireNonNull(submitted, "submitted table config must not be null");
    JsonNode restored = restoreTableConfigTree(tableConfigTree(submitted),
        stored == null ? null : tableConfigTree(stored));
    return toTableConfig(restored, "Unable to restore redacted table config");
  }

  private static JsonNode restoreTableConfigTree(JsonNode config, @Nullable JsonNode previous) {
    Map<JsonPointer, ObjectNode> semanticMaps = new HashMap<>();
    for (JsonPointer path : SEMANTIC_KEY_MAPS) {
      JsonNode columns = config.at(path);
      if (!columns.isObject()) {
        continue;
      }
      JsonNode storedColumns = previous == null ? null : previous.at(path);
      ObjectNode transformed = JsonUtils.newObjectNode();
      for (Map.Entry<String, JsonNode> entry : columns.properties()) {
        String key = entry.getKey();
        JsonNode storedEntry = storedColumns == null ? null : storedColumns.get(key);
        validateStandalonePropertyMaps(entry.getValue(), storedEntry, null, false);
        transformed.set(key, restoreNode(entry.getValue(), storedEntry, null, false));
      }
      semanticMaps.put(path, transformed);
      ((ObjectNode) config.at(path.head())).remove(path.last().getMatchingProperty());
      if (previous != null && previous.at(path.head()).isObject()) {
        ((ObjectNode) previous.at(path.head())).remove(path.last().getMatchingProperty());
      }
    }
    validateStandalonePropertyMaps(config, previous, null, false);
    JsonNode result = restoreNode(config, previous, null, false, true);
    semanticMaps.forEach((path, columns) ->
        ((ObjectNode) result.at(path.head())).set(path.last().getMatchingProperty(), columns));
    return result;
  }

  private static JsonNode tableConfigTree(TableConfig tableConfig) {
    JsonNode config = tableConfig.toJsonNode();
    markTableExpressions(config);
    markSemanticKeyMaps(config);
    return config;
  }

  private static void markSemanticKeyMaps(JsonNode config) {
    markSemanticKeyMaps(config, SEMANTIC_KEY_MAPS);
    JsonNode indexingConfig = config.path(TableConfig.INDEXING_CONFIG_KEY);
    markSemanticKeyMaps(indexingConfig, INDEXING_COLUMN_MAPS);
    for (JsonNode tierOverride : indexingConfig.path(TableConfig.TIER_OVERWRITES_KEY)) {
      markSemanticKeyMaps(tierOverride, INDEXING_COLUMN_MAPS);
    }
    markSemanticKeyMap(indexingConfig, TableConfig.TIER_OVERWRITES_KEY);
    for (JsonNode fieldConfig : config.path(TableConfig.FIELD_CONFIG_LIST_KEY)) {
      markSemanticKeyMap(fieldConfig, TableConfig.TIER_OVERWRITES_KEY);
    }
  }

  private static void markSemanticKeyMaps(JsonNode config, List<JsonPointer> paths) {
    for (JsonPointer path : paths) {
      markSemanticKeyMap(config.at(path.head()), path.last().getMatchingProperty());
    }
  }

  private static void markSemanticKeyMap(JsonNode parent, String fieldName) {
    JsonNode map = parent.path(fieldName);
    if (map.isObject()) {
      ((ObjectNode) parent).set(fieldName, new SemanticKeyMapNode((ObjectNode) map));
    }
  }

  @Nullable
  private static String credentialPropertyName(JsonNode parent, String fieldName) {
    return parent instanceof SemanticKeyMapNode ? null : fieldName;
  }

  private static void markTableExpressions(JsonNode config) {
    markExpression(config.at(FILTER_CONFIG), "filterFunction");
    markTransformExpressions(config.at(TRANSFORM_CONFIGS));
    markTransformExpressions(config.at(POST_PARTIAL_UPSERT_TRANSFORMS));
    markExpression(config.at(MATERIALIZED_VIEW_TASK), MaterializedViewTask.DEFINED_SQL_KEY);
    markExpressions(config.at(EXPRESSION_OVERRIDES));
    // Keep these expressions in the enrichment array so restoreArray can still bind credentials to each full element.
    for (JsonNode enrichment : config.at(ENRICHMENT_CONFIGS)) {
      markExpressions(getEnrichmentExpressions(enrichment));
    }
  }

  private static void markTransformExpressions(JsonNode transforms) {
    for (JsonNode transform : transforms) {
      markExpression(transform, "transformFunction");
    }
  }

  private static JsonNode getEnrichmentExpressions(JsonNode enrichment) {
    // Only the built-in column generator defines fieldToFunctionMap as a map of column names to expressions.
    return "generateColumn".equals(enrichment.path("enricherType").asText())
        ? enrichment.at(ENRICHMENT_FUNCTIONS) : MissingNode.getInstance();
  }

  private static void markExpressions(JsonNode expressions) {
    if (expressions.isObject()) {
      expressions.fieldNames().forEachRemaining(field -> markExpression(expressions, field));
    }
  }

  private static void markExpression(JsonNode parent, String field) {
    JsonNode expression = parent.get(field);
    if (expression != null && expression.isTextual()) {
      ((ObjectNode) parent).set(field, new ExpressionNode(expression.textValue()));
    }
  }

  /// Redacts credentials from a diagnostic that was produced while handling the supplied table config. This preserves
  /// useful validation context without allowing literal config credentials to reach an error response or log record.
  public static String redactDiagnostic(@Nullable String diagnostic, TableConfig tableConfig) {
    Objects.requireNonNull(tableConfig, "tableConfig must not be null");
    if (diagnostic == null || diagnostic.isEmpty()) {
      return "Invalid table config";
    }
    // A diagnostic can contain the resolved value of a placeholder even though the unresolved config never contains
    // that literal. There is no sound string-level way to discover and remove such a value, so fail closed.
    if (containsPlaceholder(tableConfig.toJsonNode())) {
      return "Invalid table config";
    }
    String redacted = redactStructuredCredentials(diagnostic);
    List<String> literalCredentials = new ArrayList<>();
    collectLiteralCredentials(tableConfigTree(tableConfig), null, false, literalCredentials);
    literalCredentials.sort(Comparator.comparingInt(String::length).reversed());
    for (String credential : literalCredentials) {
      if (!credential.isEmpty() && !isPlaceholder(credential)) {
        redacted = redacted.replace(credential, REDACTION_MARKER);
        redacted = redacted.replace(jsonEscaped(credential), REDACTION_MARKER);
      }
    }
    return redacted;
  }

  private static String jsonEscaped(String value) {
    try {
      String json = JsonUtils.objectToString(value);
      return json.substring(1, json.length() - 1);
    } catch (IOException e) {
      return value;
    }
  }

  /// Returns whether replacing the JSON Pointer target with the supplied literal would reproduce its current masked
  /// representation under this policy. This permits whole-leaf JAAS and URI replacements without allowing an override
  /// to change non-credential content such as a URI host or JAAS principal.
  public static boolean isValidCredentialOverride(JsonNode tableConfigNode, String jsonPointer, String replacement) {
    Objects.requireNonNull(tableConfigNode, "tableConfigNode must not be null");
    Objects.requireNonNull(jsonPointer, "jsonPointer must not be null");
    Objects.requireNonNull(replacement, "replacement must not be null");
    String[] segments = jsonPointer.split("/", -1);
    if (segments.length <= 1 || !segments[0].isEmpty()) {
      return false;
    }
    JsonNode node = tableConfigNode;
    boolean parentSensitive = false;
    String fieldName = null;
    for (int i = 1; i < segments.length; i++) {
      String segment = decodeJsonPointerSegment(segments[i]);
      if (node.isObject()) {
        JsonNode parent = node;
        fieldName = isSemanticKeyMap(tableConfigNode, parent) ? null : segment;
        parentSensitive |= isSensitiveKey(fieldName);
        node = parent.get(segment);
      } else if (node.isArray()) {
        int index;
        try {
          index = Integer.parseInt(segment);
        } catch (NumberFormatException e) {
          return false;
        }
        node = index >= 0 && index < node.size() ? node.get(index) : null;
      } else {
        return false;
      }
      if (node == null) {
        return false;
      }
    }
    if (!node.isTextual()) {
      return false;
    }
    String current = node.textValue();
    if (isExpressionPath(tableConfigNode, JsonPointer.compile(jsonPointer))) {
      return expressionContainsMarker(current) && redactExpression(replacement).equals(current);
    }
    boolean hasPolicyMarker = isPlaceholder(current) ? isMaskedPlaceholder(current)
        : parentSensitive && REDACTION_MARKER.equals(current) || containsCredentialMarker(current);
    return hasPolicyMarker && redactText(fieldName, replacement, parentSensitive).equals(current);
  }

  private static boolean isSemanticKeyMap(JsonNode config, JsonNode node) {
    if (SEMANTIC_KEY_MAPS.stream().anyMatch(path -> config.at(path) == node)) {
      return true;
    }
    JsonNode indexingConfig = config.path(TableConfig.INDEXING_CONFIG_KEY);
    JsonNode tierOverrides = indexingConfig.path(TableConfig.TIER_OVERWRITES_KEY);
    if (tierOverrides == node || INDEXING_COLUMN_MAPS.stream().anyMatch(path -> indexingConfig.at(path) == node)) {
      return true;
    }
    for (JsonNode tierOverride : tierOverrides) {
      if (INDEXING_COLUMN_MAPS.stream().anyMatch(path -> tierOverride.at(path) == node)) {
        return true;
      }
    }
    for (JsonNode fieldConfig : config.path(TableConfig.FIELD_CONFIG_LIST_KEY)) {
      if (fieldConfig.get(TableConfig.TIER_OVERWRITES_KEY) == node) {
        return true;
      }
    }
    return false;
  }

  private static boolean isExpressionPath(JsonNode config, JsonPointer path) {
    JsonPointer parent = path.head();
    String field = path.last().getMatchingProperty();
    if (EXPRESSION_OVERRIDES.equals(parent) || "filterFunction".equals(field) && FILTER_CONFIG.equals(parent)
        || "transformFunction".equals(field) && (TRANSFORM_CONFIGS.equals(parent.head())
            || POST_PARTIAL_UPSERT_TRANSFORMS.equals(parent.head()))
        || MaterializedViewTask.DEFINED_SQL_KEY.equals(field) && MATERIALIZED_VIEW_TASK.equals(parent)) {
      return true;
    }
    JsonNode map = config.at(parent);
    if (!map.isObject()) {
      return false;
    }
    for (JsonNode enrichment : config.at(ENRICHMENT_CONFIGS)) {
      if (map == getEnrichmentExpressions(enrichment)) {
        return true;
      }
    }
    return false;
  }

  private static String decodeJsonPointerSegment(String segment) {
    return segment.replace("~1", "/").replace("~0", "~");
  }

  private static boolean containsPlaceholder(JsonNode node) {
    if (node.isObject()) {
      for (JsonNode value : node) {
        if (containsPlaceholder(value)) {
          return true;
        }
      }
      return false;
    }
    if (node.isArray()) {
      for (JsonNode value : node) {
        if (containsPlaceholder(value)) {
          return true;
        }
      }
      return false;
    }
    return node.isTextual() && node.textValue().contains("${");
  }

  private static void collectLiteralCredentials(JsonNode node, @Nullable String fieldName, boolean parentSensitive,
      List<String> credentials) {
    boolean sensitive = parentSensitive || isSensitiveKey(fieldName);
    if (node.isObject()) {
      for (Map.Entry<String, JsonNode> field : node.properties()) {
        collectLiteralCredentials(field.getValue(), credentialPropertyName(node, field.getKey()), sensitive,
            credentials);
      }
      return;
    }
    if (node.isArray()) {
      for (JsonNode element : node) {
        collectLiteralCredentials(element, fieldName, sensitive, credentials);
      }
      return;
    }
    if (!node.isValueNode()) {
      return;
    }
    if (node instanceof ExpressionNode) {
      collectExpressionCredentials(node.textValue(), credentials);
    } else if (sensitive) {
      if (!node.isTextual() || !isPlaceholder(node.textValue())) {
        credentials.add(node.asText());
      }
    } else if (node.isTextual() && !isPlaceholder(node.textValue())) {
      collectStructuredLiteralCredentials(node.textValue(), credentials);
    }
  }

  private static void collectStructuredLiteralCredentials(String value, List<String> credentials) {
    JsonNode structuredJson = tryParseStructuredJson(value);
    if (structuredJson != null) {
      collectLiteralCredentials(structuredJson, null, false, credentials);
      return;
    }
    List<UriSpan> uriSpans = findUriSpans(value);
    int offset = 0;
    for (UriSpan span : uriSpans) {
      collectAssignmentLiteralCredentials(value.substring(offset, span._start), credentials);
      collectUriLiteralCredentials(value.substring(span._start, span._end), credentials);
      offset = span._end;
    }
    collectAssignmentLiteralCredentials(value.substring(offset), credentials);
  }

  private static void collectAssignmentLiteralCredentials(String value, List<String> credentials) {
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(value);
    while (matcher.find()) {
      String credential = unquote(matcher.group(3));
      if (isSensitiveKey(matcher.group(2)) && !isPlaceholder(credential)) {
        credentials.add(credential);
      }
    }
  }

  private static void collectUriLiteralCredentials(String uri, List<String> credentials) {
    UriParts parts = new UriParts(uri);
    if (parts._userInfo != null) {
      for (String credential : splitOutsidePlaceholders(parts._userInfo, ':')) {
        if (!credential.isEmpty() && !isPlaceholder(credential)) {
          credentials.add(credential);
        }
      }
    }
    collectUriParameterLiteralCredentials(parts._query, credentials);
    collectUriParameterLiteralCredentials(parameterLikeFragment(parts._fragment), credentials);
  }

  private static void collectUriParameterLiteralCredentials(@Nullable String parameters,
      List<String> credentials) {
    if (parameters == null) {
      return;
    }
    for (String parameter : splitQuery(parameters)) {
      int equalsIndex = parameter.indexOf('=');
      if (equalsIndex < 0) {
        continue;
      }
      String key = stripQueryPrefix(parameter.substring(0, equalsIndex));
      String value = parameter.substring(equalsIndex + 1);
      if (isSensitiveQueryKey(key) && !isPlaceholder(value)) {
        credentials.add(value);
        String decoded = decodeQueryValue(value);
        if (decoded != null && !decoded.equals(value)) {
          credentials.add(decoded);
        }
      } else if (!isPlaceholder(value)) {
        collectStructuredLiteralCredentials(value, credentials);
        String decoded = decodeQueryValue(value);
        if (decoded != null && !decoded.equals(value)) {
          collectStructuredLiteralCredentials(decoded, credentials);
        }
      }
    }
  }

  private static JsonNode redactNode(JsonNode node, @Nullable String fieldName, boolean parentSensitive) {
    return redactNode(node, fieldName, parentSensitive, true);
  }

  private static JsonNode redactNode(JsonNode node, @Nullable String fieldName, boolean parentSensitive,
      boolean allowRedactedExpressions) {
    if (node instanceof ExpressionNode) {
      String expression = node.textValue();
      String redacted = redactExpression(expression);
      if (!allowRedactedExpressions && (!redacted.equals(expression) || expressionContainsMarker(expression))) {
        throw new RedactedExpressionException();
      }
      return new ExpressionNode(redacted);
    }
    boolean sensitive = parentSensitive || isSensitiveKey(fieldName);
    if (node.isObject()) {
      ObjectNode copy = node instanceof SemanticKeyMapNode ? new SemanticKeyMapNode() : JsonUtils.newObjectNode();
      for (Map.Entry<String, JsonNode> field : node.properties()) {
        copy.set(field.getKey(), redactNode(field.getValue(), credentialPropertyName(node, field.getKey()), sensitive,
            allowRedactedExpressions));
      }
      return copy;
    }
    if (node.isArray()) {
      ArrayNode copy = JsonUtils.newArrayNode();
      for (JsonNode element : node) {
        copy.add(redactNode(element, fieldName, sensitive, allowRedactedExpressions));
      }
      return copy;
    }
    if (node.isTextual()) {
      return JsonUtils.objectToJsonNode(redactText(fieldName, node.textValue(), sensitive));
    }
    if (sensitive && node.isValueNode() && !node.isNull()) {
      return JsonUtils.objectToJsonNode(REDACTION_MARKER);
    }
    return node.deepCopy();
  }

  private static JsonNode restoreNode(JsonNode submitted, @Nullable JsonNode stored, @Nullable String fieldName,
      boolean parentSensitive) {
    return restoreNode(submitted, stored, fieldName, parentSensitive, false);
  }

  private static JsonNode restoreNode(JsonNode submitted, @Nullable JsonNode stored, @Nullable String fieldName,
      boolean parentSensitive, boolean tableRoot) {
    if (submitted instanceof ExpressionNode) {
      if (!expressionContainsMarker(submitted.textValue())) {
        return submitted;
      }
      if (stored != null && stored.isTextual() && submitted.textValue().equals(redactExpression(stored.textValue()))) {
        return stored;
      }
      throw unresolvedMarker();
    }
    boolean sensitive = parentSensitive || isSensitiveKey(fieldName);
    if (submitted.isObject()) {
      validateObjectSecurityIdentity((ObjectNode) submitted, stored, fieldName, sensitive);
      ObjectNode copy = JsonUtils.newObjectNode();
      for (Map.Entry<String, JsonNode> field : submitted.properties()) {
        JsonNode storedChild = stored != null && stored.isObject() ? stored.get(field.getKey()) : null;
        String key = field.getKey();
        JsonNode value = field.getValue();
        if (tableRoot && TableConfig.TIER_CONFIGS_LIST_KEY.equals(key) && value.isArray()) {
          copy.set(key, restoreArray((ArrayNode) value, storedChild, key, sensitive, true));
        } else {
          copy.set(key, restoreNode(value, storedChild, credentialPropertyName(submitted, key), sensitive));
        }
      }
      return copy;
    }
    if (submitted.isArray()) {
      return restoreArray((ArrayNode) submitted, stored, fieldName, sensitive, false);
    }
    if (sensitive && submitted.isTextual() && REDACTION_MARKER.equals(submitted.textValue())) {
      if (stored == null || stored.isContainerNode()) {
        throw unresolvedMarker();
      }
      return stored.deepCopy();
    }
    if (!submitted.isTextual()) {
      return submitted.deepCopy();
    }

    String submittedValue = submitted.textValue();
    String storedValue = stored != null && stored.isTextual() ? stored.textValue() : null;
    if (isMaskedPlaceholder(submittedValue)) {
      // Only the stored placeholder for the same variable can supply the masked default.
      if (storedValue == null || !isPlaceholder(storedValue)
          || !placeholderKey(storedValue).equals(placeholderKey(submittedValue))
          || !redactText(fieldName, storedValue, sensitive).equals(submittedValue)) {
        throw unresolvedMarker();
      }
      return JsonUtils.objectToJsonNode(storedValue);
    }
    if (isPlaceholder(submittedValue)) {
      return submitted.deepCopy();
    }
    if (sensitive) {
      if (submittedValue.contains(REDACTION_MARKER)) {
        throw unresolvedMarker();
      }
      return submitted.deepCopy();
    }

    if (storedValue != null) {
      String redactedStoredValue = redactText(fieldName, storedValue, false);
      if (!storedValue.equals(redactedStoredValue) && submittedValue.equals(redactedStoredValue)) {
        return JsonUtils.objectToJsonNode(storedValue);
      }
    }
    if (containsCredentialMarker(submittedValue)) {
      if (storedValue == null) {
        throw unresolvedMarker();
      }
      return JsonUtils.objectToJsonNode(restoreStructuredCredentials(submittedValue, storedValue));
    }
    return submitted.deepCopy();
  }

  private static void validateStandalonePropertyMaps(JsonNode submitted, @Nullable JsonNode stored,
      @Nullable String fieldName, boolean parentSensitive) {
    if (stored == null || !submitted.isObject() || !stored.isObject()) {
      // Arrays have their own credential binding in restoreArray.
      return;
    }
    if (isFlatPropertyMap(submitted) || isFlatPropertyMap(stored)) {
      if (containsRestorableMarker(submitted, fieldName, parentSensitive)
          && !redactNode(submitted, fieldName, parentSensitive)
              .equals(redactNode(stored, fieldName, parentSensitive))) {
        throw unresolvedMarker();
      }
      return;
    }
    boolean sensitive = parentSensitive || isSensitiveKey(fieldName);
    for (Map.Entry<String, JsonNode> field : submitted.properties()) {
      validateStandalonePropertyMaps(field.getValue(), stored.get(field.getKey()), field.getKey(), sensitive);
    }
  }

  private static boolean isFlatPropertyMap(JsonNode object) {
    return object.properties().stream()
        .allMatch(field -> field.getValue().isTextual() || field.getValue().isNull());
  }

  private static JsonNode restoreArray(ArrayNode submitted, @Nullable JsonNode stored, @Nullable String fieldName,
      boolean sensitive, boolean tierConfigs) {
    ArrayNode previous = stored != null && stored.isArray() ? (ArrayNode) stored : JsonUtils.newArrayNode();
    ArrayNode redactedPrevious = (ArrayNode) redactNode(previous, fieldName, sensitive);
    ArrayNode restored = JsonUtils.newArrayNode();
    if (submitted.equals(redactedPrevious)) {
      // Preserve duplicates by position only when the whole array is unchanged.
      for (int i = 0; i < submitted.size(); i++) {
        restored.add(restoreNode(submitted.get(i), previous.get(i), fieldName, sensitive));
      }
      return restored;
    }
    if (tierConfigs) {
      for (int i = 0; i < redactedPrevious.size(); i++) {
        redactedPrevious.set(i, tierCredentialBinding(redactedPrevious.get(i)));
      }
    }
    boolean[] usedStoredElements = new boolean[previous.size()];
    for (JsonNode submittedElement : submitted) {
      if (!containsRestorableMarker(submittedElement, fieldName, sensitive)) {
        restored.add(restoreNode(submittedElement, null, fieldName, sensitive));
        continue;
      }
      JsonNode credentialBinding = tierConfigs ? tierCredentialBinding(submittedElement) : submittedElement;
      int match = findExactStoredArrayElement(credentialBinding, redactedPrevious, usedStoredElements);
      if (match < 0) {
        throw unresolvedMarker();
      }
      usedStoredElements[match] = true;
      restored.add(restoreNode(submittedElement, previous.get(match), fieldName, sensitive));
    }
    return restored;
  }

  private static JsonNode tierCredentialBinding(JsonNode tier) {
    // Segment age controls when segments move. Keep every other field in the comparison, including backend options.
    JsonNode age = tier.get("segmentAge");
    if (age == null || containsRestorableMarker(age, "segmentAge", false)) {
      return tier;
    }
    ObjectNode binding = tier.deepCopy();
    binding.remove("segmentAge");
    return binding;
  }

  private static int findExactStoredArrayElement(JsonNode submittedElement, JsonNode redactedStored,
      boolean[] usedStoredElements) {
    int candidate = -1;
    for (int i = 0; i < redactedStored.size(); i++) {
      if (!usedStoredElements[i] && submittedElement.equals(redactedStored.get(i))) {
        if (candidate >= 0) {
          return -1;
        }
        candidate = i;
      }
    }
    return candidate;
  }

  private static void validateObjectSecurityIdentity(ObjectNode submitted, @Nullable JsonNode stored,
      @Nullable String fieldName, boolean parentSensitive) {
    if (stored == null || !stored.isObject()
        || !containsRestorableMarker(submitted, fieldName, parentSensitive)) {
      return;
    }
    ObjectNode redactedStored = (ObjectNode) redactNode(stored, fieldName, parentSensitive);
    rejectNormalizedKeyAliases(submitted);
    Map<String, String> submittedIdentity = new HashMap<>();
    collectObjectSecurityIdentity(submitted, "", fieldName, parentSensitive, submittedIdentity);
    Map<String, String> storedIdentity = new HashMap<>();
    collectObjectSecurityIdentity(redactedStored, "", fieldName, parentSensitive, storedIdentity);
    if (!submittedIdentity.equals(storedIdentity)) {
      throw unresolvedMarker();
    }
    validateCredentialPairs(submitted, redactedStored);
    validateCredentialEndpointBindings(submitted, redactedStored);
  }

  private static void rejectNormalizedKeyAliases(JsonNode node) {
    if (node.isObject()) {
      Map<String, String> normalizedToRaw = new HashMap<>();
      for (Map.Entry<String, JsonNode> field : node.properties()) {
        if (field.getValue() instanceof ExpressionNode) {
          continue;
        }
        if (!(node instanceof SemanticKeyMapNode)) {
          String normalized = normalizeKey(field.getKey());
          String previous = normalizedToRaw.putIfAbsent(normalized, field.getKey());
          if (previous != null && !previous.equals(field.getKey())) {
            throw unresolvedMarker();
          }
        }
        rejectNormalizedKeyAliases(field.getValue());
      }
    } else if (node.isArray()) {
      for (JsonNode element : node) {
        rejectNormalizedKeyAliases(element);
      }
    }
  }

  private static void collectObjectSecurityIdentity(JsonNode node, String path, @Nullable String fieldName,
      boolean parentSensitive, Map<String, String> identity) {
    if (node.isObject()) {
      for (Map.Entry<String, JsonNode> field : node.properties()) {
        String childPath = path.isEmpty() ? field.getKey() : path + "." + field.getKey();
        String propertyName = credentialPropertyName(node, field.getKey());
        JsonNode value = field.getValue();
        if (isObjectOwnerIdentityField(propertyName) && value.isValueNode()
            && !containsRestorableMarker(value, propertyName, parentSensitive)) {
          identity.put(childPath, value.toString());
        }
        collectObjectSecurityIdentity(value, childPath, propertyName, parentSensitive, identity);
      }
      return;
    }
    // Array elements are matched and validated independently by restoreArray.
  }

  private static boolean isObjectOwnerIdentityField(@Nullable String fieldName) {
    if (fieldName == null) {
      return false;
    }
    String normalized = normalizeKey(fieldName);
    return normalized.equals("user") || normalized.equals("username") || normalized.equals("principal")
        || normalized.equals("accountname")
        || normalized.endsWith("brokerlist") || normalized.endsWith("bootstrapservers")
        || isExecutableClassSelectorKey(normalized)
        || normalized.endsWith("clientemail");
  }

  private static boolean isExecutableClassSelectorKey(String normalizedKey) {
    return normalizedKey.equals("class") || normalizedKey.endsWith("interceptorclasses")
        || normalizedKey.endsWith("metricreporters") || normalizedKey.endsWith("partitionassignmentstrategy")
        || normalizedKey.endsWith("deserializer") || normalizedKey.endsWith("serializer")
        || normalizedKey.endsWith("partitionerclass") || normalizedKey.endsWith("oauthprovidertype")
        || normalizedKey.contains("fsazureaccountoauthprovidertype")
        || normalizedKey.endsWith("securityproviders")
        || normalizedKey.endsWith("classname")
        || normalizedKey.endsWith("factoryclass") || normalizedKey.endsWith("providerclass")
        || normalizedKey.endsWith("decoderclass") || normalizedKey.endsWith("callbackhandlerclass")
        || normalizedKey.endsWith("loginmoduleclass") || normalizedKey.endsWith("loginclass")
        || normalizedKey.endsWith("credentialsprovider")
        || normalizedKey.endsWith("credentialprovider");
  }

  private static void validateCredentialPairs(ObjectNode submitted, ObjectNode redactedStored) {
    Map<String, JsonNode> submittedFields = normalizedFields(submitted);
    Map<String, JsonNode> storedFields = normalizedFields(redactedStored);
    validateCredentialPair(submittedFields, storedFields,
        List.of("accesskey", "accesskeyid", "awsaccesskeyid"), List.of("secretkey", "secretaccesskey"));
    validateCredentialPair(submittedFields, storedFields,
        List.of("clientid", "applicationid"), List.of("clientsecret"));
    validateCredentialPair(submittedFields, storedFields,
        List.of("sharedaccesskeyname", "sharedaccesspolicyname"), List.of("sharedaccesskey"));
    validateCredentialPair(submittedFields, storedFields,
        List.of("username", "user", "principal", "accountname"),
        List.of("passwords", "password", "passwd", "pwd", "passphrases", "passphrase"));
    for (Map.Entry<String, JsonNode> field : submitted.properties()) {
      JsonNode storedChild = redactedStored.get(field.getKey());
      if (field.getValue().isObject() && storedChild != null && storedChild.isObject()) {
        validateCredentialPairs((ObjectNode) field.getValue(), (ObjectNode) storedChild);
      }
    }
  }

  private static void validateCredentialEndpointBindings(ObjectNode submitted, ObjectNode redactedStored) {
    if (submitted instanceof SemanticKeyMapNode) {
      return;
    }
    Map<String, String> submittedEndpoints = collectEndpointBindings(submitted);
    Map<String, String> storedEndpoints = collectEndpointBindings(redactedStored);
    for (Map.Entry<String, JsonNode> field : submitted.properties()) {
      String normalizedKey = normalizeKey(field.getKey());
      String credentialSuffix = sensitiveBindingSuffix(normalizedKey);
      if (credentialSuffix == null || !containsRestorableMarker(field.getValue(), field.getKey(), false)) {
        continue;
      }
      String prefix = normalizedKey.substring(0, normalizedKey.length() - credentialSuffix.length());
      if (!endpointBindingsForPrefix(submittedEndpoints, prefix)
          .equals(endpointBindingsForPrefix(storedEndpoints, prefix))) {
        throw unresolvedMarker();
      }
    }
  }

  private static Map<String, String> collectEndpointBindings(ObjectNode node) {
    Map<String, String> endpoints = new HashMap<>();
    for (Map.Entry<String, JsonNode> field : node.properties()) {
      String normalizedKey = normalizeKey(field.getKey());
      String endpointSuffix = endpointBindingSuffix(normalizedKey);
      JsonNode value = field.getValue();
      if (endpointSuffix != null && value.isValueNode()
          && !containsRestorableMarker(value, field.getKey(), false)) {
        String prefix = normalizedKey.substring(0, normalizedKey.length() - endpointSuffix.length());
        endpoints.put(prefix + ':' + normalizedKey, value.toString());
      }
    }
    return endpoints;
  }

  private static Map<String, String> endpointBindingsForPrefix(Map<String, String> bindings, String prefix) {
    Map<String, String> result = new HashMap<>();
    String mapPrefix = prefix + ':';
    for (Map.Entry<String, String> binding : bindings.entrySet()) {
      if (binding.getKey().startsWith(mapPrefix)) {
        result.put(binding.getKey(), binding.getValue());
      }
    }
    return result;
  }

  @Nullable
  private static String endpointBindingSuffix(String normalizedKey) {
    return matchingSuffix(normalizedKey,
        List.of("bootstrapservers", "serviceurl", "baseurl", "endpoint", "server", "host", "url", "uri"));
  }

  @Nullable
  private static String sensitiveBindingSuffix(String normalizedKey) {
    return matchingSuffix(normalizedKey, List.of(
        "secretaccesskey", "sharedaccesskey", "accesskeyid", "accesskey", "secretkey", "privatekey",
        "accountkey", "storagekey", "clientkey", "hmackey", "encryptionkey", "signingkey", "apikey",
        "passphrases", "passphrase", "passwords", "password", "credentials", "credential", "secrets",
        "secret", "tokens", "token", "passwd", "pwd", "signature", "authorization", "authheader", "auth"));
  }

  private static Map<String, JsonNode> normalizedFields(ObjectNode node) {
    if (node instanceof SemanticKeyMapNode) {
      return Map.of();
    }
    Map<String, JsonNode> fields = new HashMap<>();
    for (Map.Entry<String, JsonNode> field : node.properties()) {
      fields.put(normalizeKey(field.getKey()), field.getValue());
    }
    return fields;
  }

  private static void validateCredentialPair(Map<String, JsonNode> submitted, Map<String, JsonNode> stored,
      List<String> identityKeys, List<String> secretKeys) {
    for (Map.Entry<String, JsonNode> secret : submitted.entrySet()) {
      String secretSuffix = matchingSuffix(secret.getKey(), secretKeys);
      if (secretSuffix == null || !containsRestorableMarker(secret.getValue(), null, true)) {
        continue;
      }
      String prefix = secret.getKey().substring(0, secret.getKey().length() - secretSuffix.length());
      JsonNode submittedIdentity = firstFieldWithPrefix(submitted, identityKeys, prefix);
      JsonNode storedIdentity = firstFieldWithPrefix(stored, identityKeys, prefix);
      if (!Objects.equals(submittedIdentity, storedIdentity)) {
        throw unresolvedMarker();
      }
    }
  }

  @Nullable
  private static JsonNode firstFieldWithPrefix(Map<String, JsonNode> fields, List<String> keys, String prefix) {
    for (Map.Entry<String, JsonNode> field : fields.entrySet()) {
      String suffix = matchingSuffix(field.getKey(), keys);
      if (suffix != null && field.getKey().substring(0, field.getKey().length() - suffix.length()).equals(prefix)) {
        return field.getValue();
      }
    }
    return null;
  }

  @Nullable
  private static String matchingSuffix(String normalizedKey, List<String> suffixes) {
    for (String suffix : suffixes) {
      if (normalizedKey.equals(suffix) || normalizedKey.endsWith(suffix)) {
        return suffix;
      }
    }
    return null;
  }

  private static boolean containsRestorableMarker(JsonNode node, @Nullable String fieldName,
      boolean parentSensitive) {
    if (node instanceof ExpressionNode) {
      return expressionContainsMarker(node.textValue());
    }
    boolean sensitive = parentSensitive || isSensitiveKey(fieldName);
    if (node.isObject()) {
      for (Map.Entry<String, JsonNode> field : node.properties()) {
        if (containsRestorableMarker(field.getValue(), credentialPropertyName(node, field.getKey()), sensitive)) {
          return true;
        }
      }
      return false;
    }
    if (node.isArray()) {
      for (JsonNode element : node) {
        if (containsRestorableMarker(element, fieldName, sensitive)) {
          return true;
        }
      }
      return false;
    }
    if (!node.isTextual()) {
      return false;
    }
    String value = node.textValue();
    if (isPlaceholder(value)) {
      return isMaskedPlaceholder(value);
    }
    if (!value.contains(REDACTION_MARKER)) {
      return false;
    }
    return sensitive || containsCredentialMarker(value);
  }

  /// A config cannot be returned in the legacy representation because an expression has a redacted credential.
  public static final class RedactedExpressionException extends IllegalArgumentException {
    private RedactedExpressionException() {
      super("Legacy table config JSON is unavailable because an expression contains a redacted credential. "
          + "For ingestion, set tableSpec.tableConfigURI to a separately provisioned table config.");
    }
  }

  private static UnresolvedCredentialException unresolvedMarker() {
    return new UnresolvedCredentialException();
  }

  /// A submitted redaction marker could not be bound to its original credential. The message is safe to return
  /// to the caller because it contains only fixed guidance.
  public static final class UnresolvedCredentialException extends IllegalArgumentException {
    private UnresolvedCredentialException() {
      super("Unable to retain a redacted credential. Fetch a fresh versioned configuration and leave the affected "
          + "entry unchanged, or supply the credential again.");
    }
  }

  private static String redactText(@Nullable String fieldName, String value, boolean sensitive) {
    boolean sensitiveValue = sensitive || isSensitiveKey(fieldName);
    if (isPlaceholder(value)) {
      return redactPlaceholder(value, sensitiveValue);
    }
    if (sensitiveValue) {
      return REDACTION_MARKER;
    }
    return redactStructuredCredentials(value);
  }

  /// Redacts the default segment of a `${VAR:default}` placeholder: wholesale under a credential-bearing key, and by
  /// the structured-text policy elsewhere so a URI or assignment default still hides its credentials. The variable
  /// name is preserved because the restore path matches on it.
  private static String redactPlaceholder(String placeholder, boolean sensitive) {
    int defaultStart = placeholderDefaultStart(placeholder);
    if (defaultStart < 0 || defaultStart == placeholder.length() - 1) {
      return placeholder;
    }
    String defaultValue = placeholder.substring(defaultStart, placeholder.length() - 1);
    String redactedDefault = sensitive ? REDACTION_MARKER : redactStructuredCredentials(defaultValue);
    return placeholder.substring(0, defaultStart) + redactedDefault + "}";
  }

  /// Returns the index at which the default of a placeholder starts, or -1 when it declares no default.
  private static int placeholderDefaultStart(String placeholder) {
    int separator = placeholder.indexOf(':', 2);
    return separator < 0 ? -1 : separator + 1;
  }

  private static String placeholderKey(String placeholder) {
    int separator = placeholder.indexOf(':', 2);
    return placeholder.substring(2, separator < 0 ? placeholder.length() - 1 : separator);
  }

  /// Returns whether a placeholder's default carries [#REDACTION_MARKER], meaning [#redactPlaceholder] produced it
  /// and only the stored config can restore the default.
  private static boolean isMaskedPlaceholder(String value) {
    if (!isPlaceholder(value)) {
      return false;
    }
    int defaultStart = placeholderDefaultStart(value);
    return defaultStart >= 0 && value.substring(defaultStart, value.length() - 1).contains(REDACTION_MARKER);
  }

  private static boolean isPlaceholder(String value) {
    if (value.length() < 4 || !value.startsWith("${")) {
      return false;
    }

    int keyEnd = value.indexOf(':', 2);
    if (keyEnd < 0) {
      keyEnd = value.length() - 1;
    }
    if (keyEnd == 2) {
      return false;
    }
    for (int i = 2; i < keyEnd; i++) {
      char current = value.charAt(i);
      if (Character.isWhitespace(current) || current == '{' || current == '}') {
        return false;
      }
    }
    return value.endsWith("}");
  }

  private static boolean isSensitiveKey(@Nullable String fieldName) {
    if (fieldName == null) {
      return false;
    }
    String normalized = normalizeKey(fieldName);
    if (normalized.isEmpty() || normalized.equals("usekeytab")) {
      return false;
    }
    return normalized.endsWith("password") || normalized.endsWith("passwords")
        || normalized.endsWith("passwd") || normalized.endsWith("pwd")
        || normalized.endsWith("passphrase") || normalized.endsWith("passphrases")
        || normalized.endsWith("secret") || normalized.endsWith("secrets")
        || normalized.endsWith("token") || normalized.endsWith("tokens")
        || normalized.endsWith("credential") || normalized.endsWith("credentials")
        || normalized.endsWith("accesskey") || normalized.endsWith("accesskeyid")
        || normalized.endsWith("apikey") || normalized.endsWith("secretkey")
        || normalized.endsWith("privatekey") || normalized.endsWith("accountkey")
        || normalized.endsWith("storagekey") || normalized.endsWith("sharedkey")
        || normalized.endsWith("masterkey") || normalized.endsWith("clientkey")
        || normalized.endsWith("hmackey") || normalized.endsWith("encryptionkey")
        || normalized.endsWith("signingkey") || normalized.endsWith("keytab")
        || normalized.equals("sig") || normalized.endsWith("signature")
        || normalized.equals("auth")
        || normalized.endsWith("authorization") || normalized.endsWith("authheader")
        || normalized.endsWith("serviceaccountjson") || normalized.endsWith("credentialjson")
        || normalized.equals("gcpkey") || normalized.endsWith("jsonkey")
        || normalized.endsWith("sslkeypem") || normalized.endsWith("sslkeystorekey")
        || normalized.contains("basicauthuserinfo")
        || normalized.contains("fsazureaccountkey")
        || normalized.contains("fsazureaccountoauth2clientsecret")
        || normalized.contains("fsazuresas");
  }

  private static boolean isSensitiveQueryKey(String key) {
    String decoded = decodeQueryKey(key);
    return decoded == null || isSensitiveQueryKeyLiteral(key)
        || !decoded.equals(key) && isSensitiveQueryKeyLiteral(decoded);
  }

  private static boolean isSensitiveQueryKeyLiteral(String key) {
    String normalized = normalizeKey(key);
    return isSensitiveKey(key) || normalized.equals("xamzcredential") || normalized.equals("xgoogcredential")
        || normalized.equals("auth") || normalized.equals("code") || normalized.equals("key")
        || normalized.equals("assertion") || normalized.equals("clientassertion") || normalized.equals("jwt")
        || normalized.equals("ticket") || normalized.equals("samlresponse") || normalized.equals("session")
        || normalized.equals("sessionid") || normalized.equals("sessionkey") || normalized.equals("sid");
  }

  @Nullable
  private static String decodeQueryKey(String key) {
    try {
      return URLDecoder.decode(key, StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static String normalizeQueryKey(String key) {
    String decoded = decodeQueryKey(key);
    return normalizeKey(decoded != null ? decoded : key);
  }

  private static String normalizeKey(String key) {
    return NON_ALPHANUMERIC_PATTERN.matcher(key.toLowerCase(Locale.ROOT)).replaceAll("");
  }

  /// Redacts credentials in SQL literals, URIs and assignments inside a Groovy ingestion script.
  /// Expression comparisons outside assignments retain their original text.
  public static String redactExpression(String value) {
    if (isPlaceholder(value)) {
      return redactPlaceholder(value, false);
    }
    StringBuilder result = new StringBuilder(value.length());
    int offset = 0;
    for (ExpressionValue part : findExpressionValues(value)) {
      result.append(value, offset, part._start);
      result.append(part.redact(value.substring(part._start, part._end)));
      offset = part._end;
    }
    return result.append(value, offset, value.length()).toString();
  }

  /// Returns whether a table config expression contains a credential marker produced by the display policy.
  public static boolean expressionContainsMarker(String value) {
    if (!value.contains(REDACTION_MARKER)) {
      return false;
    }
    if (isPlaceholder(value)) {
      return isMaskedPlaceholder(value);
    }
    for (ExpressionValue part : findExpressionValues(value)) {
      if (part.containsMarker(value.substring(part._start, part._end))) {
        return true;
      }
    }
    return false;
  }

  private static void collectExpressionCredentials(String value, List<String> credentials) {
    for (ExpressionValue part : findExpressionValues(value)) {
      part.collectCredentials(value.substring(part._start, part._end), credentials);
    }
  }

  private static List<ExpressionValue> findExpressionValues(String expression) {
    List<ExpressionValue> values = new ArrayList<>();
    int scriptEnd = findGroovyScriptEnd(expression);
    if (scriptEnd >= 0) {
      Set<String> inputs = getGroovyInputs(expression, scriptEnd);
      Matcher tokens = GROOVY_SCRIPT_TOKEN_PATTERN.matcher(expression).region(GROOVY_SCRIPT_OPEN.length(), scriptEnd);
      Matcher assignmentValue = GROOVY_ASSIGNMENT_VALUE_PATTERN.matcher(expression);
      Matcher inputReference = GROOVY_INPUT_REFERENCE_PATTERN.matcher(expression);
      while (tokens.find()) {
        String key = tokens.group("key");
        if (key == null) {
          values.add(ExpressionValue.quoted(tokens, ExpressionSyntax.GROOVY));
        } else if (isSensitiveKey(key) && assignmentValue.region(tokens.end(), scriptEnd).lookingAt()) {
          tokens.region(assignmentValue.end(), scriptEnd);
          if (!inputs.isEmpty() && inputReference.region(assignmentValue.start(), scriptEnd).lookingAt()
              && inputs.contains(inputReference.group(1))) {
            continue;
          }
          values.add(assignmentValue.group("single") == null && assignmentValue.group("double") == null
              ? new ExpressionValue(assignmentValue.start(), assignmentValue.end(), "", ExpressionSyntax.ASSIGNMENT)
              : ExpressionValue.quoted(assignmentValue, ExpressionSyntax.ASSIGNMENT));
        }
      }
    }
    Matcher literals = SQL_EXPRESSION_LITERAL_PATTERN.matcher(expression).region(scriptEnd + 1, expression.length());
    while (literals.find()) {
      values.add(ExpressionValue.quoted(literals, ExpressionSyntax.SQL));
    }

    List<ExpressionValue> parts = new ArrayList<>();
    int offset = 0;
    for (ExpressionValue value : values) {
      addExpressionUris(expression, offset, value._start, parts);
      parts.add(value);
      offset = value._end;
    }
    addExpressionUris(expression, offset, expression.length(), parts);
    return parts;
  }

  /// Find the script parsed by GroovyFunctionEvaluator: a braced script with optional comma-separated arguments.
  private static int findGroovyScriptEnd(String expression) {
    int closingParen = expression.length() - 1;
    if (closingParen <= GROOVY_SCRIPT_OPEN.length() || expression.charAt(closingParen) != ')'
        || !expression.regionMatches(true, 0, GROOVY_SCRIPT_OPEN, 0, GROOVY_SCRIPT_OPEN.length())) {
      return -1;
    }
    int closingBrace = closingParen - 1;
    return expression.charAt(closingBrace) == '}' ? closingBrace : expression.lastIndexOf("},", closingBrace - 2);
  }

  private static Set<String> getGroovyInputs(String expression, int scriptEnd) {
    if (expression.charAt(scriptEnd + 1) != ',') {
      return Set.of();
    }
    Set<String> inputs = new HashSet<>();
    for (String argument : expression.substring(scriptEnd + 2, expression.length() - 1).split(",")) {
      inputs.add(argument.trim());
    }
    // These names resolve to Groovy's own values.
    inputs.removeAll(Set.of("true", "false", "null", "this", "super"));
    return inputs;
  }

  private static void addExpressionUris(String expression, int start, int end, List<ExpressionValue> values) {
    for (UriSpan uri : findUriSpans(expression.substring(start, end), false)) {
      values.add(new ExpressionValue(start + uri._start, start + uri._end, "", ExpressionSyntax.URI));
    }
  }

  private static String redactStructuredCredentials(String value) {
    JsonNode structuredJson = tryParseStructuredJson(value);
    if (structuredJson != null) {
      JsonNode redactedJson = redactNode(structuredJson, null, false);
      return redactedJson.equals(structuredJson) ? value : redactedJson.toString();
    }
    List<UriSpan> uriSpans = findUriSpans(value);
    StringBuilder result = new StringBuilder(value.length());
    int offset = 0;
    for (UriSpan span : uriSpans) {
      result.append(redactCredentialAssignments(value.substring(offset, span._start)));
      result.append(redactUri(value.substring(span._start, span._end)));
      offset = span._end;
    }
    result.append(redactCredentialAssignments(value.substring(offset)));
    return result.toString();
  }

  private static String redactCredentialAssignments(String value) {
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(value);
    StringBuffer result = new StringBuffer();
    while (matcher.find()) {
      if (!isSensitiveKey(matcher.group(2))) {
        continue;
      }
      String assignmentValue = matcher.group(3);
      String unquotedValue = unquote(assignmentValue);
      if (isPlaceholder(unquotedValue)) {
        continue;
      }
      String replacementValue = quoteLike(assignmentValue, REDACTION_MARKER);
      matcher.appendReplacement(result, Matcher.quoteReplacement(matcher.group(1) + replacementValue));
    }
    matcher.appendTail(result);
    return result.toString();
  }

  private static boolean containsCredentialMarker(String value) {
    if (!value.contains(REDACTION_MARKER)) {
      return false;
    }
    JsonNode structuredJson = tryParseStructuredJson(value);
    if (structuredJson != null) {
      return containsRestorableMarker(structuredJson, null, false);
    }
    List<UriSpan> uriSpans = findUriSpans(value);
    int offset = 0;
    for (UriSpan span : uriSpans) {
      if (assignmentSegmentContainsCredentialMarker(value.substring(offset, span._start))
          || uriContainsCredentialMarker(value.substring(span._start, span._end))) {
        return true;
      }
      offset = span._end;
    }
    return assignmentSegmentContainsCredentialMarker(value.substring(offset));
  }

  private static boolean assignmentSegmentContainsCredentialMarker(String value) {
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(value);
    while (matcher.find()) {
      String assignmentValue = unquote(matcher.group(3));
      if (isSensitiveKey(matcher.group(2)) && !isPlaceholder(assignmentValue)
          && assignmentValue.contains(REDACTION_MARKER)) {
        return true;
      }
    }
    return false;
  }

  private static String restoreStructuredCredentials(String submitted, String stored) {
    JsonNode submittedJson = tryParseStructuredJson(submitted);
    JsonNode storedJson = tryParseStructuredJson(stored);
    if (submittedJson != null || storedJson != null) {
      if (submittedJson == null || storedJson == null || submittedJson.isObject() != storedJson.isObject()) {
        throw unresolvedMarker();
      }
      return restoreNode(submittedJson, storedJson, null, false).toString();
    }
    String redactedStored = redactStructuredCredentials(stored);
    if (!structuredSecurityIdentity(submitted).equals(structuredSecurityIdentity(redactedStored))) {
      throw unresolvedMarker();
    }
    validateStructuredCredentialPairs(submitted, redactedStored);
    String restoredUris = restoreUriCredentials(submitted, stored);
    return restoreCredentialAssignments(restoredUris, stored);
  }

  private static String structuredSecurityIdentity(String value) {
    StringBuilder identity = new StringBuilder();
    Matcher moduleMatcher = JAAS_MODULE_PATTERN.matcher(value);
    while (moduleMatcher.find()) {
      identity.append("module:").append(moduleMatcher.group(1)).append(';');
    }
    Matcher assignmentMatcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(value);
    while (assignmentMatcher.find()) {
      String key = assignmentMatcher.group(2);
      if (!isSecurityIdentityAssignmentKey(key)) {
        continue;
      }
      String assignmentValue = unquote(assignmentMatcher.group(3));
      identity.append(normalizeKey(key)).append(':').append(assignmentValue).append(';');
    }
    return identity.toString();
  }

  private static boolean isSecurityIdentityAssignmentKey(String key) {
    String normalized = normalizeKey(key);
    return normalized.equals("user") || normalized.equals("username") || normalized.equals("principal")
        || normalized.equals("accountname") || normalized.endsWith("clientid") || normalized.endsWith("applicationid")
        || normalized.endsWith("accesskeyid") || normalized.endsWith("sharedaccesskeyname")
        || normalized.endsWith("sharedaccesspolicyname") || normalized.endsWith("accesskeyname")
        || normalized.endsWith("endpoint") || normalized.endsWith("host") || normalized.endsWith("server")
        || normalized.endsWith("url") || normalized.endsWith("uri")
        || isExecutableClassSelectorKey(normalized);
  }

  private static void validateStructuredCredentialPairs(String submitted, String redactedStored) {
    Map<String, List<String>> submittedValues = collectAssignmentValues(submitted);
    Map<String, List<String>> storedValues = collectAssignmentValues(redactedStored);
    validateStructuredCredentialPair(submittedValues, storedValues,
        List.of("username", "user", "principal", "accountname"),
        List.of("passwords", "password", "passwd", "pwd", "passphrases", "passphrase"));
  }

  private static Map<String, List<String>> collectAssignmentValues(String value) {
    Map<String, List<String>> result = new HashMap<>();
    List<UriSpan> uriSpans = findUriSpans(value);
    int offset = 0;
    for (UriSpan span : uriSpans) {
      collectAllAssignmentValues(value.substring(offset, span._start), result);
      offset = span._end;
    }
    collectAllAssignmentValues(value.substring(offset), result);
    return result;
  }

  private static void collectAllAssignmentValues(String segment, Map<String, List<String>> values) {
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(segment);
    while (matcher.find()) {
      values.computeIfAbsent(normalizeKey(matcher.group(2)), ignored -> new ArrayList<>())
          .add(unquote(matcher.group(3)));
    }
  }

  private static void validateStructuredCredentialPair(Map<String, List<String>> submitted,
      Map<String, List<String>> stored, List<String> identityKeys, List<String> secretKeys) {
    for (Map.Entry<String, List<String>> secret : submitted.entrySet()) {
      String secretSuffix = matchingSuffix(secret.getKey(), secretKeys);
      if (secretSuffix == null || secret.getValue().stream().noneMatch(TableConfigRedactionUtils::markerValue)) {
        continue;
      }
      String prefix = secret.getKey().substring(0, secret.getKey().length() - secretSuffix.length());
      if (!Objects.equals(uniqueAssignmentIdentity(submitted, identityKeys, prefix),
          uniqueAssignmentIdentity(stored, identityKeys, prefix))) {
        throw unresolvedMarker();
      }
    }
  }

  private static boolean markerValue(String value) {
    return !isPlaceholder(value) && value.contains(REDACTION_MARKER);
  }

  @Nullable
  private static String uniqueAssignmentIdentity(Map<String, List<String>> values, List<String> keys,
      String prefix) {
    String identity = null;
    for (Map.Entry<String, List<String>> field : values.entrySet()) {
      String suffix = matchingSuffix(field.getKey(), keys);
      if (suffix == null
          || !field.getKey().substring(0, field.getKey().length() - suffix.length()).equals(prefix)) {
        continue;
      }
      for (String value : field.getValue()) {
        if (identity != null && !identity.equals(value)) {
          throw unresolvedMarker();
        }
        identity = value;
      }
    }
    return identity;
  }

  private static String restoreUriCredentials(String submitted, String stored) {
    List<UriSpan> submittedSpans = findUriSpans(submitted);
    List<UriSpan> storedSpans = findUriSpans(stored);
    boolean[] usedStoredUris = new boolean[storedSpans.size()];
    StringBuilder result = new StringBuilder(submitted.length());
    int offset = 0;
    for (UriSpan submittedSpan : submittedSpans) {
      String submittedUri = submitted.substring(submittedSpan._start, submittedSpan._end);
      result.append(submitted, offset, submittedSpan._start);
      if (!uriContainsCredentialMarker(submittedUri)) {
        result.append(submittedUri);
      } else {
        int match = findStoredUri(submittedUri, stored, storedSpans, usedStoredUris);
        if (match < 0) {
          throw unresolvedMarker();
        }
        UriSpan storedSpan = storedSpans.get(match);
        String storedUri = stored.substring(storedSpan._start, storedSpan._end);
        result.append(restoreUri(submittedUri, storedUri));
        usedStoredUris[match] = true;
      }
      offset = submittedSpan._end;
    }
    result.append(submitted, offset, submitted.length());
    return result.toString();
  }

  private static int findStoredUri(String submittedUri, String stored, List<UriSpan> storedSpans,
      boolean[] usedStoredUris) {
    int match = -1;
    for (int i = 0; i < storedSpans.size(); i++) {
      if (usedStoredUris[i]) {
        continue;
      }
      UriSpan span = storedSpans.get(i);
      String candidate = stored.substring(span._start, span._end);
      if (submittedUri.equals(redactUri(candidate))) {
        if (match >= 0) {
          return -1;
        }
        match = i;
      }
    }
    return match;
  }

  private static String restoreCredentialAssignments(String submitted, String stored) {
    Map<String, List<String>> storedValues = collectCredentialAssignmentValues(stored);
    List<UriSpan> uriSpans = findUriSpans(submitted);
    StringBuilder result = new StringBuilder(submitted.length());
    int offset = 0;
    for (UriSpan span : uriSpans) {
      result.append(restoreCredentialAssignmentsInSegment(submitted.substring(offset, span._start), storedValues));
      result.append(submitted, span._start, span._end);
      offset = span._end;
    }
    result.append(restoreCredentialAssignmentsInSegment(submitted.substring(offset), storedValues));
    return result.toString();
  }

  private static Map<String, List<String>> collectCredentialAssignmentValues(String value) {
    Map<String, List<String>> result = new HashMap<>();
    List<UriSpan> uriSpans = findUriSpans(value);
    int offset = 0;
    for (UriSpan span : uriSpans) {
      collectCredentialAssignmentValuesFromSegment(value.substring(offset, span._start), result);
      offset = span._end;
    }
    collectCredentialAssignmentValuesFromSegment(value.substring(offset), result);
    return result;
  }

  private static void collectCredentialAssignmentValuesFromSegment(String segment,
      Map<String, List<String>> values) {
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(segment);
    while (matcher.find()) {
      if (isSensitiveKey(matcher.group(2))) {
        values.computeIfAbsent(normalizeKey(matcher.group(2)), ignored -> new ArrayList<>()).add(matcher.group(3));
      }
    }
  }

  private static String restoreCredentialAssignmentsInSegment(String segment,
      Map<String, List<String>> storedValues) {
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(segment);
    StringBuffer result = new StringBuffer();
    while (matcher.find()) {
      if (!isSensitiveKey(matcher.group(2))) {
        continue;
      }
      String submittedValue = unquote(matcher.group(3));
      if (isPlaceholder(submittedValue)) {
        continue;
      }
      if (REDACTION_MARKER.equals(submittedValue)) {
        String storedValue = uniqueStoredValue(storedValues.get(normalizeKey(matcher.group(2))));
        matcher.appendReplacement(result, Matcher.quoteReplacement(matcher.group(1) + storedValue));
      } else if (submittedValue.contains(REDACTION_MARKER)) {
        throw unresolvedMarker();
      }
    }
    matcher.appendTail(result);
    return result.toString();
  }

  private static String uniqueStoredValue(@Nullable List<String> storedValues) {
    if (storedValues == null || storedValues.isEmpty()) {
      throw unresolvedMarker();
    }
    String value = storedValues.get(0);
    for (int i = 1; i < storedValues.size(); i++) {
      if (!value.equals(storedValues.get(i))) {
        throw unresolvedMarker();
      }
    }
    return value;
  }

  private static String unquote(String value) {
    if (value.length() >= 2) {
      char first = value.charAt(0);
      if ((first == '\'' || first == '"') && value.charAt(value.length() - 1) == first) {
        return value.substring(1, value.length() - 1);
      }
    }
    return value;
  }

  private static String quoteLike(String original, String replacement) {
    if (original.length() >= 2) {
      char first = original.charAt(0);
      if ((first == '\'' || first == '"') && original.charAt(original.length() - 1) == first) {
        return first + replacement + first;
      }
    }
    return replacement;
  }

  private static List<UriSpan> findUriSpans(String value) {
    return findUriSpans(value, true);
  }

  private static List<UriSpan> findUriSpans(String value, boolean matchAssignments) {
    List<UriSpan> spans = new ArrayList<>();
    int slash = value.indexOf("//");
    if (slash < 0) {
      return spans;
    }
    Matcher assignments = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(value);
    boolean hasAssignment = matchAssignments && assignments.find();
    int from = 0;
    while (slash >= 0) {
      int start = uriReferenceStart(value, slash, from);
      while (hasAssignment && assignments.end(3) <= start) {
        hasAssignment = assignments.find();
      }
      if (hasAssignment && assignments.start(2) >= from && assignments.start(3) <= start
          && isSensitiveKey(assignments.group(2))) {
        // A credential assignment outside a URI owns its entire value, including URI punctuation.
        from = assignments.end(3);
      } else {
        int end = findUriEnd(value, slash + 2);
        spans.add(new UriSpan(start, end));
        from = end;
      }
      slash = value.indexOf("//", from);
    }
    return spans;
  }

  private static int uriReferenceStart(String value, int slash, int lowerBound) {
    if (slash <= lowerBound || value.charAt(slash - 1) != ':') {
      return slash;
    }
    int start = slash - 1;
    int firstLetter = slash;
    while (start > lowerBound) {
      char c = value.charAt(start - 1);
      if (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
        firstLetter = start - 1;
      } else if (!(c >= '0' && c <= '9' || c == '+' || c == '-' || c == '.')) {
        break;
      }
      start--;
    }
    return firstLetter;
  }

  private static int findUriEnd(String value, int from) {
    int nextSlash = value.indexOf("//", from);
    int nextStart = nextSlash < 0 ? -1 : uriReferenceStart(value, nextSlash, from);
    int placeholderDepth = 0;
    boolean inAuthority = true;
    int lastUserInfoTerminator = -2;
    for (int i = from; i < value.length(); i++) {
      char c = value.charAt(i);
      if (startsPlaceholder(value, i)) {
        placeholderDepth++;
        continue;
      }
      if (placeholderDepth > 0) {
        if (c == '{' && value.charAt(i - 1) != '$') {
          placeholderDepth++;
        } else if (c == '}') {
          placeholderDepth--;
        }
        continue;
      }
      if (i == nextStart) {
        return i;
      }
      if (i >= nextSlash && nextSlash >= 0) {
        nextSlash = value.indexOf("//", i + 1);
        nextStart = nextSlash < 0 ? -1 : uriReferenceStart(value, nextSlash, i + 1);
      }
      if (Character.isWhitespace(c) || ((c == '\'' || c == '"') && !isEscaped(value, i))) {
        return i;
      }
      if (c == '/' || c == '?' || c == '#') {
        inAuthority = false;
      }
      if (c == ',' || c == ';') {
        if (inAuthority && lastUserInfoTerminator == -2) {
          lastUserInfoTerminator = findLastUserInfoTerminator(value, i + 1);
        }
        if (!(inAuthority && i < lastUserInfoTerminator)
            && (startsWithUriScheme(value, i + 1) || startsWithAssignment(value, i + 1))) {
          return i;
        }
      }
    }
    return value.length();
  }

  private static int findLastUserInfoTerminator(String value, int from) {
    int placeholderDepth = 0;
    int last = -1;
    for (int i = from; i < value.length(); i++) {
      char c = value.charAt(i);
      if (startsPlaceholder(value, i)) {
        placeholderDepth++;
        continue;
      }
      if (placeholderDepth > 0) {
        if (c == '{' && value.charAt(i - 1) != '$') {
          placeholderDepth++;
        } else if (c == '}') {
          placeholderDepth--;
        }
        continue;
      }
      if (c == '@') {
        last = i;
      }
      if (c == '/' || c == '?' || c == '#' || Character.isWhitespace(c)
          || (c == '\'' || c == '"') && !isEscaped(value, i)) {
        break;
      }
    }
    return last;
  }

  private static boolean startsWithUriScheme(String value, int from) {
    int index = from;
    while (index < value.length() && Character.isWhitespace(value.charAt(index))) {
      index++;
    }
    Matcher matcher = URI_REFERENCE_PATTERN.matcher(value);
    matcher.region(index, value.length());
    return matcher.lookingAt();
  }

  private static boolean startsWithAssignment(String value, int from) {
    int index = from;
    while (index < value.length() && Character.isWhitespace(value.charAt(index))) {
      index++;
    }
    Matcher matcher = CREDENTIAL_ASSIGNMENT_PATTERN.matcher(value);
    matcher.region(index, value.length());
    return matcher.lookingAt() && matcher.start(2) == index;
  }

  private static boolean startsPlaceholder(String value, int index) {
    return value.charAt(index) == '$' && index + 1 < value.length() && value.charAt(index + 1) == '{';
  }

  private static boolean isEscaped(String value, int index) {
    int slashCount = 0;
    for (int i = index - 1; i >= 0 && value.charAt(i) == '\\'; i--) {
      slashCount++;
    }
    return slashCount % 2 != 0;
  }

  private static String redactUri(String uri) {
    UriParts parts = new UriParts(uri);
    return parts.rebuild(redactUserInfo(parts._userInfo), redactQuery(parts._query), redactFragment(parts._fragment));
  }

  private static String restoreUri(String submitted, String stored) {
    UriParts submittedParts = new UriParts(submitted);
    UriParts storedParts = new UriParts(stored);
    String userInfo = restoreUserInfo(submittedParts._userInfo, storedParts._userInfo);
    String query = restoreQuery(submittedParts._query, storedParts._query);
    String fragment = restoreFragment(submittedParts._fragment, storedParts._fragment);
    return submittedParts.rebuild(userInfo, query, fragment);
  }

  private static boolean uriContainsCredentialMarker(String uri) {
    UriParts parts = new UriParts(uri);
    if (parts._userInfo != null) {
      for (String part : splitOutsidePlaceholders(parts._userInfo, ':')) {
        if (!isPlaceholder(part) && part.contains(REDACTION_MARKER)) {
          return true;
        }
      }
    }
    return queryContainsCredentialMarker(parts._query)
        || queryContainsCredentialMarker(parameterLikeFragment(parts._fragment));
  }

  private static String redactFragment(String fragment) {
    String parameters = parameterLikeFragment(fragment);
    return parameters != null ? transformQuery(parameters, null) : fragment;
  }

  private static String restoreFragment(String submitted, String stored) {
    String submittedParameters = parameterLikeFragment(submitted);
    if (submittedParameters == null || !queryContainsCredentialMarker(submittedParameters)) {
      return submitted;
    }
    String storedParameters = parameterLikeFragment(stored);
    return transformQuery(submittedParameters, collectQueryValues(storedParameters));
  }

  @Nullable
  private static String parameterLikeFragment(String fragment) {
    return fragment.indexOf('=') >= 0 ? fragment : null;
  }

  @Nullable
  private static String redactUserInfo(@Nullable String userInfo) {
    if (userInfo == null) {
      return null;
    }
    List<String> parts = splitOutsidePlaceholders(userInfo, ':');
    for (int i = 0; i < parts.size(); i++) {
      String part = parts.get(i);
      if (!part.isEmpty() && !isPlaceholder(part)) {
        parts.set(i, REDACTION_MARKER);
      }
    }
    return String.join(":", parts);
  }

  @Nullable
  private static String restoreUserInfo(@Nullable String submitted, @Nullable String stored) {
    if (submitted == null || !submitted.contains(REDACTION_MARKER)) {
      return submitted;
    }
    if (stored == null) {
      throw unresolvedMarker();
    }
    List<String> submittedParts = splitOutsidePlaceholders(submitted, ':');
    List<String> storedParts = splitOutsidePlaceholders(stored, ':');
    if (submittedParts.size() != storedParts.size()) {
      throw unresolvedMarker();
    }
    for (int i = 0; i < submittedParts.size(); i++) {
      String part = submittedParts.get(i);
      if (isPlaceholder(part)) {
        continue;
      } else if (REDACTION_MARKER.equals(part)) {
        submittedParts.set(i, storedParts.get(i));
      } else if (part.contains(REDACTION_MARKER)) {
        throw unresolvedMarker();
      }
    }
    return String.join(":", submittedParts);
  }

  @Nullable
  private static String redactQuery(@Nullable String query) {
    if (query == null || query.length() <= 1) {
      return query;
    }
    return transformQuery(query, null);
  }

  @Nullable
  private static String restoreQuery(@Nullable String submitted, @Nullable String stored) {
    if (submitted == null || !submitted.contains(REDACTION_MARKER)) {
      return submitted;
    }
    Map<String, List<String>> storedValues = collectQueryValues(stored);
    return transformQuery(submitted, storedValues);
  }

  private static String transformQuery(String query, @Nullable Map<String, List<String>> storedValues) {
    StringBuilder result = new StringBuilder(query.length());
    int start = 0;
    int placeholderDepth = 0;
    for (int i = 0; i <= query.length(); i++) {
      if (i < query.length()) {
        char c = query.charAt(i);
        if (startsPlaceholder(query, i)) {
          placeholderDepth++;
          continue;
        }
        if (placeholderDepth > 0) {
          if (c == '{' && query.charAt(i - 1) != '$') {
            placeholderDepth++;
          } else if (c == '}') {
            placeholderDepth--;
          }
          continue;
        }
        if (c != '&' && c != ';') {
          continue;
        }
      }
      result.append(transformQueryParameter(query.substring(start, i), storedValues));
      if (i < query.length()) {
        result.append(query.charAt(i));
      }
      start = i + 1;
    }
    return result.toString();
  }

  private static String transformQueryParameter(String parameter,
      @Nullable Map<String, List<String>> storedValues) {
    int equalsIndex = parameter.indexOf('=');
    if (equalsIndex < 0) {
      return parameter;
    }
    String key = stripQueryPrefix(parameter.substring(0, equalsIndex));
    String keyPrefix = parameter.substring(0, equalsIndex + 1);
    String value = parameter.substring(equalsIndex + 1);
    if (isSensitiveQueryKey(key)) {
      if (storedValues == null) {
        return keyPrefix + (isPlaceholder(value) ? value : REDACTION_MARKER);
      }
      if (isPlaceholder(value)) {
        return parameter;
      }
      if (REDACTION_MARKER.equals(value)) {
        return keyPrefix + uniqueStoredValue(storedValues.get(normalizeQueryKey(key)));
      }
      if (value.contains(REDACTION_MARKER)) {
        throw unresolvedMarker();
      }
      return parameter;
    }
    if (storedValues == null) {
      return keyPrefix + redactQueryValue(value);
    }
    if (queryValueContainsCredentialMarker(value)) {
      String storedValue = uniqueStoredValue(storedValues.get(normalizeQueryKey(key)));
      return keyPrefix + restoreQueryValue(value, storedValue);
    }
    return parameter;
  }

  private static String redactQueryValue(String value) {
    String redacted = redactStructuredCredentials(value);
    if (!redacted.equals(value)) {
      return redacted;
    }
    String decoded = decodeQueryValue(value);
    if (decoded == null || decoded.equals(value)) {
      return value;
    }
    String redactedDecoded = redactStructuredCredentials(decoded);
    return redactedDecoded.equals(decoded) ? value : encodeQueryValue(redactedDecoded);
  }

  private static String restoreQueryValue(String submitted, String stored) {
    if (containsCredentialMarker(submitted)) {
      return restoreStructuredCredentials(submitted, stored);
    }
    String decodedSubmitted = decodeQueryValue(submitted);
    String decodedStored = decodeQueryValue(stored);
    if (decodedSubmitted == null || decodedStored == null || !containsCredentialMarker(decodedSubmitted)) {
      throw unresolvedMarker();
    }
    return encodeQueryValue(restoreStructuredCredentials(decodedSubmitted, decodedStored));
  }

  private static boolean queryValueContainsCredentialMarker(String value) {
    if (isPlaceholder(value)) {
      return false;
    }
    if (containsCredentialMarker(value)) {
      return true;
    }
    String decoded = decodeQueryValue(value);
    return decoded != null && !decoded.equals(value) && containsCredentialMarker(decoded);
  }

  @Nullable
  private static String decodeQueryValue(String value) {
    try {
      return URLDecoder.decode(value, StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static String encodeQueryValue(String value) {
    String encodedMarker = URLEncoder.encode(REDACTION_MARKER, StandardCharsets.UTF_8);
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20")
        .replace(encodedMarker, REDACTION_MARKER);
  }

  private static String stripQueryPrefix(String key) {
    return key.startsWith("?") ? key.substring(1) : key;
  }

  private static Map<String, List<String>> collectQueryValues(@Nullable String query) {
    Map<String, List<String>> result = new HashMap<>();
    if (query == null) {
      return result;
    }
    for (String parameter : splitQuery(query)) {
      int equalsIndex = parameter.indexOf('=');
      if (equalsIndex < 0) {
        continue;
      }
      String key = stripQueryPrefix(parameter.substring(0, equalsIndex));
      result.computeIfAbsent(normalizeQueryKey(key), ignored -> new ArrayList<>())
          .add(parameter.substring(equalsIndex + 1));
    }
    return result;
  }

  private static boolean queryContainsCredentialMarker(@Nullable String query) {
    if (query == null || !query.contains(REDACTION_MARKER)) {
      return false;
    }
    for (String parameter : splitQuery(query)) {
      int equalsIndex = parameter.indexOf('=');
      if (equalsIndex < 0) {
        continue;
      }
      String key = stripQueryPrefix(parameter.substring(0, equalsIndex));
      String value = parameter.substring(equalsIndex + 1);
      if ((isSensitiveQueryKey(key) && !isPlaceholder(value) && value.contains(REDACTION_MARKER))
          || !isSensitiveQueryKey(key) && queryValueContainsCredentialMarker(value)) {
        return true;
      }
    }
    return false;
  }

  private static List<String> splitQuery(String query) {
    List<String> result = new ArrayList<>();
    int start = 0;
    int placeholderDepth = 0;
    for (int i = 0; i <= query.length(); i++) {
      if (i < query.length()) {
        char c = query.charAt(i);
        if (startsPlaceholder(query, i)) {
          placeholderDepth++;
          continue;
        }
        if (placeholderDepth > 0) {
          if (c == '{' && query.charAt(i - 1) != '$') {
            placeholderDepth++;
          } else if (c == '}') {
            placeholderDepth--;
          }
          continue;
        }
        if (c != '&' && c != ';') {
          continue;
        }
      }
      result.add(query.substring(start, i));
      start = i + 1;
    }
    return result;
  }

  private static List<String> splitOutsidePlaceholders(String value, char delimiter) {
    List<String> result = new ArrayList<>();
    int start = 0;
    int placeholderDepth = 0;
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (startsPlaceholder(value, i)) {
        placeholderDepth++;
        continue;
      }
      if (placeholderDepth > 0) {
        if (c == '{' && value.charAt(i - 1) != '$') {
          placeholderDepth++;
        } else if (c == '}') {
          placeholderDepth--;
        }
      } else if (c == delimiter) {
        result.add(value.substring(start, i));
        start = i + 1;
      }
    }
    result.add(value.substring(start));
    return result;
  }

  private static int findOutsidePlaceholder(String value, char target, int from, int to) {
    int placeholderDepth = 0;
    for (int i = from; i < to; i++) {
      char c = value.charAt(i);
      if (startsPlaceholder(value, i)) {
        placeholderDepth++;
        continue;
      }
      if (placeholderDepth > 0) {
        if (c == '{' && value.charAt(i - 1) != '$') {
          placeholderDepth++;
        } else if (c == '}') {
          placeholderDepth--;
        }
      } else if (c == target) {
        return i;
      }
    }
    return -1;
  }

  private static int findLastOutsidePlaceholder(String value, char target, int from, int to) {
    int result = -1;
    int placeholderDepth = 0;
    for (int i = from; i < to; i++) {
      char c = value.charAt(i);
      if (startsPlaceholder(value, i)) {
        placeholderDepth++;
        continue;
      }
      if (placeholderDepth > 0) {
        if (c == '{' && value.charAt(i - 1) != '$') {
          placeholderDepth++;
        } else if (c == '}') {
          placeholderDepth--;
        }
      } else if (c == target) {
        result = i;
      }
    }
    return result;
  }

  @Nullable
  private static JsonNode tryParseStructuredJson(String value) {
    String trimmed = value.trim();
    if (trimmed.length() < 2
        || !(trimmed.startsWith("{") && trimmed.endsWith("}")
        || trimmed.startsWith("[") && trimmed.endsWith("]"))) {
      return null;
    }
    try {
      JsonNode node = JsonUtils.stringToJsonNode(trimmed);
      return node != null && (node.isObject() || node.isArray()) ? node : null;
    } catch (IOException e) {
      return null;
    }
  }

  private static TableConfig toTableConfig(JsonNode node, String errorMessage) {
    try {
      return JsonUtils.jsonNodeToObject(node, TableConfig.class);
    } catch (IOException | RuntimeException e) {
      throw new IllegalArgumentException(errorMessage, e);
    }
  }

  private enum ExpressionSyntax {
    SQL, GROOVY, ASSIGNMENT, URI
  }

  private static final class ExpressionValue {
    private final int _start;
    private final int _end;
    private final String _quote;
    private final ExpressionSyntax _syntax;

    private ExpressionValue(int start, int end, String quote, ExpressionSyntax syntax) {
      _start = start;
      _end = end;
      _quote = quote;
      _syntax = syntax;
    }

    private static ExpressionValue quoted(Matcher matcher, ExpressionSyntax syntax) {
      boolean singleQuoted = matcher.group("single") != null;
      String group = singleQuoted ? "single" : "double";
      return new ExpressionValue(matcher.start(group), matcher.end(group), singleQuoted ? "'" : "\"", syntax);
    }

    private String quotedDelimiter() {
      return _syntax == ExpressionSyntax.SQL ? _quote + _quote : "\\" + _quote;
    }

    private String decode(String raw) {
      return _quote.isEmpty() ? raw : raw.replace(quotedDelimiter(), _quote);
    }

    private String redact(String raw) {
      if (_syntax == ExpressionSyntax.URI) {
        return redactUri(raw);
      }
      String decoded = decode(raw);
      String redacted = _syntax == ExpressionSyntax.ASSIGNMENT
          ? isPlaceholder(decoded) ? redactPlaceholder(decoded, true) : REDACTION_MARKER
          : redactStructuredText(decoded);
      if (decoded.equals(redacted)) {
        return raw;
      }
      return _quote.isEmpty() ? redacted : redacted.replace(_quote, quotedDelimiter());
    }

    private boolean containsMarker(String raw) {
      if (_syntax == ExpressionSyntax.URI) {
        return uriContainsCredentialMarker(raw);
      }
      String decoded = decode(raw);
      return isMaskedPlaceholder(decoded) || (_syntax == ExpressionSyntax.ASSIGNMENT
          ? !isPlaceholder(decoded) && decoded.contains(REDACTION_MARKER) : containsCredentialMarker(decoded));
    }

    private void collectCredentials(String raw, List<String> credentials) {
      if (_syntax == ExpressionSyntax.URI) {
        collectUriLiteralCredentials(raw, credentials);
      } else if (_syntax == ExpressionSyntax.ASSIGNMENT) {
        if (!isPlaceholder(raw)) {
          credentials.add(raw);
          String decoded = decode(raw);
          if (!decoded.equals(raw)) {
            credentials.add(decoded);
          }
        }
      } else {
        collectStructuredLiteralCredentials(decode(raw), credentials);
      }
    }
  }

  private static final class UriSpan {
    private final int _start;
    private final int _end;

    private UriSpan(int start, int end) {
      _start = start;
      _end = end;
    }
  }

  private static final class UriParts {
    private final String _prefix;
    private final String _resource;
    private final String _fragment;
    @Nullable
    private final String _userInfo;
    @Nullable
    private final String _query;

    private UriParts(String uri) {
      int schemeEnd = uri.indexOf("://") + 3;
      int queryStart = findOutsidePlaceholder(uri, '?', schemeEnd, uri.length());
      int fragmentStart = findOutsidePlaceholder(uri, '#', schemeEnd, uri.length());
      if (queryStart >= 0 && fragmentStart >= 0 && queryStart > fragmentStart) {
        queryStart = -1;
      }
      int resourceEnd = uri.length();
      if (queryStart >= 0) {
        resourceEnd = queryStart;
      }
      if (fragmentStart >= 0 && fragmentStart < resourceEnd) {
        resourceEnd = fragmentStart;
      }
      int authorityEnd = findOutsidePlaceholder(uri, '/', schemeEnd, resourceEnd);
      if (authorityEnd < 0) {
        authorityEnd = resourceEnd;
      }
      int userInfoEnd = findLastOutsidePlaceholder(uri, '@', schemeEnd, authorityEnd);
      if (userInfoEnd >= 0 && AZURE_CONTAINER_AUTHORITY_PATTERN.matcher(uri).region(0, authorityEnd).matches()) {
        userInfoEnd = -1;
      }
      int resourceStart = userInfoEnd >= 0 ? userInfoEnd + 1 : schemeEnd;

      _prefix = uri.substring(0, schemeEnd);
      _userInfo = userInfoEnd >= 0 ? uri.substring(schemeEnd, userInfoEnd) : null;
      _resource = uri.substring(resourceStart, resourceEnd);
      int queryEnd = fragmentStart >= 0 ? fragmentStart : uri.length();
      _query = queryStart >= 0 ? uri.substring(queryStart, queryEnd) : null;
      _fragment = fragmentStart >= 0 ? uri.substring(fragmentStart) : "";
    }

    private String rebuild(@Nullable String userInfo, @Nullable String query, String fragment) {
      return _prefix + (userInfo != null ? userInfo + "@" : "") + _resource
          + (query != null ? query : "") + fragment;
    }
  }

  /// A table config map whose keys are identifiers rather than property names.
  private static final class SemanticKeyMapNode extends ObjectNode {
    private static final long serialVersionUID = 1L;

    private SemanticKeyMapNode() {
      super(JsonNodeFactory.instance);
    }

    private SemanticKeyMapNode(ObjectNode object) {
      this();
      setAll(object);
    }
  }

  /// Immutable text value carrying its expression context through internal JSON copies.
  private static final class ExpressionNode extends TextNode {
    private static final long serialVersionUID = 1L;

    private ExpressionNode(String value) {
      super(value);
    }
  }
}
