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


/// Produces the display-safe form of a table config and rejects display markers on write.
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
/// The redaction marker is reserved in credential-bearing positions. Configs submitted for persistence must
/// supply credential values or unresolved references in those positions.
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
      ObjectNode copy = JsonUtils.newObjectNode();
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

  /// A submitted config still contains a marker in a credential-bearing position.
  public static final class UnresolvedCredentialException extends IllegalArgumentException {
    private UnresolvedCredentialException() {
      super("The table config contains a redacted credential. Supply the credential or an unresolved reference.");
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
  /// the structured-text policy elsewhere so a URI or assignment default still hides its credentials.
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

  /// Returns whether a placeholder's default carries [#REDACTION_MARKER].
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
    return parameters != null ? redactQueryParameters(parameters) : fragment;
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
  private static String redactQuery(@Nullable String query) {
    if (query == null || query.length() <= 1) {
      return query;
    }
    return redactQueryParameters(query);
  }

  private static String redactQueryParameters(String query) {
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
      result.append(redactQueryParameter(query.substring(start, i)));
      if (i < query.length()) {
        result.append(query.charAt(i));
      }
      start = i + 1;
    }
    return result.toString();
  }

  private static String redactQueryParameter(String parameter) {
    int equalsIndex = parameter.indexOf('=');
    if (equalsIndex < 0) {
      return parameter;
    }
    String key = stripQueryPrefix(parameter.substring(0, equalsIndex));
    String keyPrefix = parameter.substring(0, equalsIndex + 1);
    String value = parameter.substring(equalsIndex + 1);
    if (isSensitiveQueryKey(key)) {
      return keyPrefix + (isPlaceholder(value) ? value : REDACTION_MARKER);
    }
    return keyPrefix + redactQueryValue(value);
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

    private SemanticKeyMapNode(ObjectNode object) {
      super(JsonNodeFactory.instance);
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
