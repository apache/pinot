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
package org.apache.pinot.segment.local.recordtransformer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.common.function.scalar.JsonFunctions;
import org.apache.pinot.common.utils.ThrottledLogger;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.ingestion.ComplexTypeConfig;
import org.apache.pinot.spi.config.table.ingestion.ComplexTypeConfig.CollectionNotUnnestedToJson;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.recordtransformer.RecordTransformer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// A transformer to handle the complex types such as Map and Collection, with flattening and unnesting.
///
/// The map flattening rule will recursively flatten all the map types, except for those under the collection that is
/// not marked as to unnest.
///
/// For example:
///
/// ```
/// {
///    "t1":{
///       "array":[
///          {
///             "t2":{
///                "a":"v1"
///             }
///          }
///       ]
///    }
/// }
/// ```
///
/// flattens to
///
/// ```
/// {
///    "t1.array":[
///       {
///          "t2.a":"v1"
///       }
///    ]
/// }
/// ```
///
/// Two values flatten to the same name when a key contains the delimiter: with delimiter `_`, both `{"a": {"b_c": 1}}`
/// and `{"a_b": {"c": 2}}` give `a_b_c`. At every level, the keys are flattened by descending name, so the value under
/// the shorter key is kept whatever the iteration order of the map.
///
/// The unnesting rule will flatten all the collections provided, which are the paths navigating to the collections. For
/// the same example above. If the collectionToUnnest is provided as "t1.array", then the rule will unnest the
/// previous output to:
///
/// ```
/// [
///    {
///       "t1.arrayt2.a": "v1",
///    }
/// ]
/// ```
///
/// TODO: support multi-dimensional array handling
@SuppressWarnings({"rawtypes", "unchecked"})
public class ComplexTypeTransformer implements RecordTransformer {
  private static final Logger LOGGER = LoggerFactory.getLogger(ComplexTypeTransformer.class);

  public static final String DEFAULT_DELIMITER = ".";
  public static final CollectionNotUnnestedToJson DEFAULT_COLLECTION_TO_JSON_MODE =
      CollectionNotUnnestedToJson.NON_PRIMITIVE;
  private final List<String> _fieldsToUnnest;
  private final String _delimiter;
  private final CollectionNotUnnestedToJson _collectionNotUnnestedToJson;
  private final Map<String, String> _prefixesToRename;
  private final boolean _continueOnError;
  private final ThrottledLogger _throttledLogger;
  private final List<String> _fieldsToUnnestAndKeepOriginalValue;
  private Set<String> _inputColumns;

  private ComplexTypeTransformer(TableConfig tableConfig) {
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    assert ingestionConfig != null;
    ComplexTypeConfig complexTypeConfig = ingestionConfig.getComplexTypeConfig();
    assert complexTypeConfig != null;

    List<String> fieldsToUnnestFromConfig = complexTypeConfig.getFieldsToUnnest();
    if (fieldsToUnnestFromConfig != null) {
      _fieldsToUnnest = new ArrayList<>(fieldsToUnnestFromConfig);
      // NOTE: Sort the unnest fields to achieve topological sort of the collections, so that the parent collection
      // (e.g. foo) is unnested before the child collection (e.g. foo.bar).
      Collections.sort(_fieldsToUnnest);
    } else {
      _fieldsToUnnest = List.of();
    }
    _fieldsToUnnestAndKeepOriginalValue = new ArrayList<>(_fieldsToUnnest);

    _delimiter = Objects.requireNonNullElse(complexTypeConfig.getDelimiter(), DEFAULT_DELIMITER);
    _collectionNotUnnestedToJson =
        Objects.requireNonNullElse(complexTypeConfig.getCollectionNotUnnestedToJson(), DEFAULT_COLLECTION_TO_JSON_MODE);
    _prefixesToRename = Objects.requireNonNullElse(complexTypeConfig.getPrefixesToRename(), Map.of());
    _continueOnError = ingestionConfig.isContinueOnError();
    _throttledLogger = new ThrottledLogger(LOGGER, ingestionConfig);
    _inputColumns = getSourceFields(Set.of());
  }

  /// Returns a [ComplexTypeTransformer] if it is defined in the table config, `null` otherwise.
  @Nullable
  public static ComplexTypeTransformer create(TableConfig tableConfig) {
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    if (ingestionConfig != null && ingestionConfig.getComplexTypeConfig() != null) {
      return new ComplexTypeTransformer(tableConfig);
    }
    return null;
  }

  private ComplexTypeTransformer(List<String> fieldsToUnnest, String delimiter,
      CollectionNotUnnestedToJson collectionNotUnnestedToJson, Map<String, String> prefixesToRename,
      boolean continueOnError) {
    _fieldsToUnnest = fieldsToUnnest;
    _fieldsToUnnestAndKeepOriginalValue = new ArrayList<>(_fieldsToUnnest);
    _delimiter = delimiter;
    _collectionNotUnnestedToJson = collectionNotUnnestedToJson;
    _prefixesToRename = prefixesToRename;
    _continueOnError = continueOnError;
    _throttledLogger = new ThrottledLogger(LOGGER, 0.0);
    _inputColumns = getSourceFields(Set.of());
  }

  @VisibleForTesting
  static class Builder {
    private List<String> _fieldsToUnnest = List.of();
    private String _delimiter = DEFAULT_DELIMITER;
    private CollectionNotUnnestedToJson _collectionNotUnnestedToJson = DEFAULT_COLLECTION_TO_JSON_MODE;
    private Map<String, String> _prefixesToRename = Map.of();
    private boolean _continueOnError = false;

    public Builder setFieldsToUnnest(List<String> fieldsToUnnest) {
      _fieldsToUnnest = fieldsToUnnest;
      return this;
    }

    public Builder setDelimiter(String delimiter) {
      _delimiter = delimiter;
      return this;
    }

    public Builder setCollectionNotUnnestedToJson(CollectionNotUnnestedToJson collectionNotUnnestedToJson) {
      _collectionNotUnnestedToJson = collectionNotUnnestedToJson;
      return this;
    }

    public Builder setPrefixesToRename(Map<String, String> prefixesToRename) {
      _prefixesToRename = prefixesToRename;
      return this;
    }

    public Builder setContinueOnError(boolean continueOnError) {
      _continueOnError = continueOnError;
      return this;
    }

    public ComplexTypeTransformer build() {
      return new ComplexTypeTransformer(_fieldsToUnnest, _delimiter, _collectionNotUnnestedToJson, _prefixesToRename,
          _continueOnError);
    }
  }

  @Override
  public void withInputColumnsForDownstreamTransformers(Set<String> columns) {
    // The input columns passed in from the downstream transformers have their name in the context of names after
    // prefix-renaming, while the fields to unnest are before prefix-renaming.
    _fieldsToUnnestAndKeepOriginalValue.removeIf(field -> {
      String renamedField = renamePrefix(field);
      return !columns.contains(renamedField == null ? field : renamedField);
    });
    _inputColumns = getSourceFields(columns);
  }

  @Override
  public Set<String> getInputColumns() {
    return _inputColumns;
  }

  /// Returns the source fields that the fields to unnest and the given columns read downstream can come from.
  ///
  /// - Flattening names a nested value by joining the keys on its path with the delimiter, and a key can contain the
  ///   delimiter itself: with delimiter `_`, the field `a_b_c` can come from the source field `a`, `a_b` or `a_b_c`.
  /// - The columns read downstream are named after renaming: renaming the prefix `x` to `y` turns the field `xb` into
  ///   `yb`, so the column `yb` can come from `xb`. The fields to unnest are named before renaming.
  ///
  /// The result holds the fields to unnest, the columns and their names before every rename whose replacement they
  /// start with, along with every prefix of these names that ends right before an occurrence of the delimiter.
  private Set<String> getSourceFields(Set<String> downstreamColumns) {
    Set<String> sourceFields = new HashSet<>();
    for (String field : _fieldsToUnnest) {
      addFieldAndPrefixes(sourceFields, field);
    }
    for (String column : downstreamColumns) {
      addFieldAndPrefixes(sourceFields, column);
      for (Map.Entry<String, String> entry : _prefixesToRename.entrySet()) {
        String replacement = entry.getValue();
        if (column.startsWith(replacement)) {
          addFieldAndPrefixes(sourceFields, entry.getKey() + column.substring(replacement.length()));
        }
      }
    }
    return sourceFields;
  }

  /// Adds the field and every prefix of it that ends right before an occurrence of the delimiter.
  private void addFieldAndPrefixes(Set<String> sourceFields, String field) {
    sourceFields.add(field);
    // Starting at index 1 skips the empty prefix. The length bound ends the loop for an empty delimiter, which matches
    // at every index.
    int index = field.indexOf(_delimiter, 1);
    while (index > 0 && index < field.length()) {
      sourceFields.add(field.substring(0, index));
      index = field.indexOf(_delimiter, index + 1);
    }
  }

  @Override
  public List<GenericRow> transform(List<GenericRow> records) {
    List<GenericRow> transformedRecords = new ArrayList<>();
    for (GenericRow record : records) {
      try {
        List<String> columns = getKeysToFlatten(record.getFieldToValueMap());
        if (_fieldsToUnnest.isEmpty()) {
          flattenMap(record, columns);
          transformedRecords.add(record);
        } else {
          Map<String, Object> originalValues = _fieldsToUnnestAndKeepOriginalValue.isEmpty() ? null
              : record.copy(_fieldsToUnnestAndKeepOriginalValue).getFieldToValueMap();
          flattenMap(record, columns);
          List<GenericRow> unnestedRecords = List.of(record);
          for (String field : _fieldsToUnnest) {
            unnestedRecords = unnestCollection(unnestedRecords, field);
          }
          if (originalValues != null) {
            unnestedRecords.forEach(unnestedRecord -> {
              Map<String, Object> values = unnestedRecord.getFieldToValueMap();
              for (Map.Entry<String, Object> entry : originalValues.entrySet()) {
                values.putIfAbsent(entry.getKey(), entry.getValue());
              }
            });
          }
          if (record.isIncomplete()) {
            unnestedRecords.forEach(GenericRow::markIncomplete);
          }
          transformedRecords.addAll(unnestedRecords);
        }
      } catch (Exception e) {
        if (!_continueOnError) {
          throw new RuntimeException("Caught exception while transforming complex types", e);
        }
        _throttledLogger.warn("Caught exception while transforming complex types", e);
        record.markIncomplete();
      }
    }
    if (!_prefixesToRename.isEmpty()) {
      for (GenericRow record : transformedRecords) {
        try {
          renamePrefixes(record);
        } catch (Exception e) {
          if (!_continueOnError) {
            throw new RuntimeException("Caught exception while renaming prefixes", e);
          }
          _throttledLogger.warn("Caught exception while renaming prefixes", e);
          record.markIncomplete();
        }
      }
    }
    return transformedRecords;
  }

  private List<GenericRow> unnestCollection(List<GenericRow> records, String column) {
    List<GenericRow> unnestedRecords = new ArrayList<>();
    for (GenericRow record : records) {
      unnestCollection(record, column, unnestedRecords);
    }
    return unnestedRecords;
  }

  private void unnestCollection(GenericRow record, String column, List<GenericRow> list) {
    Object value = record.getValue(column);
    if (value instanceof Collection) {
      if (((Collection) value).isEmpty()) {
        // use the record itself
        list.add(record);
      } else {
        // Remove the value before flattening since we are going to add the flattened items
        record.removeValue(column);
        for (Object obj : (Collection) value) {
          GenericRow copy = flattenCollectionItem(record, obj, column);
          list.add(copy);
        }
      }
    } else if (isNonPrimitiveArray(value)) {
      if (((Object[]) value).length == 0) {
        // use the record itself
        list.add(record);
      } else {
        // Remove the value before flattening since we are going to add the flattened items
        record.removeValue(column);
        for (Object obj : (Object[]) value) {
          GenericRow copy = flattenCollectionItem(record, obj, column);
          list.add(copy);
        }
      }
    } else {
      list.add(record);
    }
  }

  private GenericRow flattenCollectionItem(GenericRow record, Object obj, String column) {
    // TODO: During the unnesting, there are columns added to the record which are not needed in downstream
    //  transformers. We should avoid adding those columns to the record to save memory. All columns needed in
    //  downstream are passed in through the `withInputColumnsForDownstreamTransformers` method.
    GenericRow copy = record.copy();
    if (obj instanceof Map) {
      Map<String, Object> map = (Map<String, Object>) obj;
      for (Map.Entry<String, Object> entry : map.entrySet()) {
        String flattenName = concat(column, entry.getKey());
        copy.putValue(flattenName, entry.getValue());
      }
    } else {
      copy.putValue(column, obj);
    }
    return copy;
  }

  /// Returns the keys of the map whose values flattening can expand, sorted by descending name.
  ///
  /// Two keys can be flattened to the same name only when one is a prefix of the other, and the shorter key sorts
  /// last, so its value is flattened last and kept.
  private static List<String> getKeysToFlatten(Map<String, Object> map) {
    List<String> keys = new ArrayList<>();
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      if (value instanceof Map || value instanceof Collection || isNonPrimitiveArray(value)) {
        keys.add(entry.getKey());
      }
    }
    keys.sort(Comparator.reverseOrder());
    return keys;
  }

  /// Recursively flatten all the Maps in the record. It will also navigate into the collections marked as "unnest" and
  /// flatten the nested maps.
  @VisibleForTesting
  protected void flattenMap(GenericRow record, List<String> columns) {
    // TODO: During the flattening, there are columns added to the record which are not needed in downstream
    //  transformers. We should avoid adding those columns to the record to save memory. All columns needed in
    //  downstream are passed in through the `withInputColumnsForDownstreamTransformers` method.
    for (String column : columns) {
      Object value = record.getValue(column);
      if (value instanceof Map) {
        Map<String, Object> map = (Map) value;
        List<String> mapColumns = new ArrayList<>();
        for (Map.Entry<String, Object> entry : new ArrayList<>(map.entrySet())) {
          String flattenName = concat(column, entry.getKey());
          Object nestedValue = entry.getValue();
          record.putValue(flattenName, nestedValue);
          if (nestedValue instanceof Map || nestedValue instanceof Collection || isNonPrimitiveArray(nestedValue)) {
            mapColumns.add(flattenName);
          }
        }
        mapColumns.sort(Comparator.reverseOrder());
        flattenMap(record, mapColumns);
      } else if (value instanceof Collection) {
        Collection collection = (Collection) value;
        if (_fieldsToUnnest.contains(column)) {
          for (Object inner : collection) {
            if (inner instanceof Map) {
              Map<String, Object> innerMap = (Map<String, Object>) inner;
              flattenMap(column, innerMap, getKeysToFlatten(innerMap));
            }
          }
        } else if (shallConvertToJson(collection)) {
          try {
            // convert the collection to JSON string
            String jsonString = JsonFunctions.jsonFormat(collection);
            record.putValue(column, jsonString);
          } catch (JsonProcessingException e) {
            throw new RuntimeException(
                String.format("Caught exception while converting value to JSON string %s", value), e);
          }
        }
      } else if (isNonPrimitiveArray(value)) {
        Object[] array = (Object[]) value;
        if (_fieldsToUnnest.contains(column)) {
          for (Object inner : array) {
            if (inner instanceof Map) {
              Map<String, Object> innerMap = (Map<String, Object>) inner;
              flattenMap(column, innerMap, getKeysToFlatten(innerMap));
            }
          }
        } else if (shallConvertToJson(array)) {
          try {
            // convert the array to JSON string
            String jsonString = JsonFunctions.jsonFormat(array);
            record.putValue(column, jsonString);
          } catch (JsonProcessingException e) {
            throw new RuntimeException(
                String.format("Caught exception while converting value to JSON string %s", value), e);
          }
        }
      }
    }
  }

  /// Renames the prefix of every column that matches a prefix to rename with the corresponding replacement.
  ///
  /// Every matching column is removed before any is put under its new name, so a column is renamed once, from the name
  /// it has before this method, even when another column is renamed into that name. A matching column without a value
  /// is removed, and leaves the column under the new name as it is.
  @VisibleForTesting
  void renamePrefixes(GenericRow record) {
    assert !_prefixesToRename.isEmpty();
    List<String> fields = new ArrayList<>();
    List<String> newNames = new ArrayList<>();
    for (String field : record.getFieldToValueMap().keySet()) {
      String newName = renamePrefix(field);
      if (newName != null) {
        fields.add(field);
        newNames.add(newName);
      }
    }
    int numFields = fields.size();
    Object[] values = new Object[numFields];
    for (int i = 0; i < numFields; i++) {
      values[i] = record.removeValue(fields.get(i));
    }
    for (int i = 0; i < numFields; i++) {
      Object value = values[i];
      if (value == null) {
        continue;
      }
      String newName = newNames.get(i);
      if (newName.isEmpty() || record.getValue(newName) != null) {
        throw new RuntimeException(
            String.format("Name conflict after attempting to rename field %s to %s", fields.get(i), newName));
      }
      record.putValue(newName, value);
    }
  }

  /// Returns the name of the field after its prefix is renamed, or `null` when no prefix to rename matches.
  @Nullable
  String renamePrefix(String field) {
    for (Map.Entry<String, String> entry : _prefixesToRename.entrySet()) {
      String prefix = entry.getKey();
      if (field.startsWith(prefix)) {
        String replacementPrefix = entry.getValue();
        String remainingColumnName = field.substring(prefix.length());
        return replacementPrefix + remainingColumnName;
      }
    }
    return null;
  }

  private boolean containPrimitives(Object[] value) {
    if (value.length == 0) {
      return true;
    }
    Object element = value[0];
    return !(element instanceof Map || element instanceof Collection || isNonPrimitiveArray(element));
  }

  /// This function assumes the collection is a homogeneous data structure that elements have same data type.
  /// So it checks the first element only.
  private boolean containPrimitives(Collection value) {
    if (value.isEmpty()) {
      return true;
    }
    Object element = value.iterator().next();
    return !(element instanceof Map || element instanceof Collection || isNonPrimitiveArray(element));
  }

  protected static boolean isNonPrimitiveArray(Object obj) {
    return obj instanceof Object[];
  }

  private void flattenMap(String path, Map<String, Object> map, Collection<String> fields) {
    for (String field : fields) {
      Object value = map.get(field);
      String concatName = concat(path, field);
      if (value instanceof Map) {
        Map<String, Object> innerMap = (Map<String, Object>) value;
        List<String> innerMapFields = new ArrayList<>();
        for (Map.Entry<String, Object> innerEntry : new ArrayList<>(innerMap.entrySet())) {
          Object innerValue = innerEntry.getValue();
          String innerConcatName = concat(field, innerEntry.getKey());
          map.put(innerConcatName, innerEntry.getValue());
          if (innerValue instanceof Map || innerValue instanceof Collection || isNonPrimitiveArray(innerValue)) {
            innerMapFields.add(innerConcatName);
          }
        }
        if (!innerMapFields.isEmpty()) {
          innerMapFields.sort(Comparator.reverseOrder());
          flattenMap(path, map, innerMapFields);
        }
      } else if (value instanceof Collection && _fieldsToUnnest.contains(concatName)) {
        Collection collection = (Collection) value;
        if (_fieldsToUnnest.contains(concatName)) {
          for (Object inner : collection) {
            if (inner instanceof Map) {
              Map<String, Object> innerMap = (Map<String, Object>) inner;
              flattenMap(concatName, innerMap, getKeysToFlatten(innerMap));
            }
          }
        } else if (shallConvertToJson(collection)) {
          try {
            // convert the collection to JSON string
            String jsonString = JsonFunctions.jsonFormat(collection);
            map.put(field, jsonString);
          } catch (JsonProcessingException e) {
            throw new RuntimeException(
                String.format("Caught exception while converting value to JSON string %s", value), e);
          }
        }
      } else if (isNonPrimitiveArray(value)) {
        Object[] array = (Object[]) value;
        if (_fieldsToUnnest.contains(concatName)) {
          for (Object inner : array) {
            if (inner instanceof Map) {
              Map<String, Object> innerMap = (Map<String, Object>) inner;
              flattenMap(concatName, innerMap, getKeysToFlatten(innerMap));
            }
          }
        } else if (shallConvertToJson(array)) {
          try {
            // convert the array to JSON string
            String jsonString = JsonFunctions.jsonFormat(array);
            map.put(field, jsonString);
          } catch (JsonProcessingException e) {
            throw new RuntimeException(
                String.format("Caught exception while converting value to JSON string %s", value), e);
          }
        }
      }
    }
  }

  private boolean shallConvertToJson(Object[] value) {
    switch (_collectionNotUnnestedToJson) {
      case ALL:
        return true;
      case NONE:
        return false;
      case NON_PRIMITIVE:
        return !containPrimitives(value);
      default:
        throw new IllegalArgumentException(
            String.format("Unsupported collectionNotUnnestedToJson %s", _collectionNotUnnestedToJson));
    }
  }

  private boolean shallConvertToJson(Collection value) {
    switch (_collectionNotUnnestedToJson) {
      case ALL:
        return true;
      case NONE:
        return false;
      case NON_PRIMITIVE:
        return !containPrimitives(value);
      default:
        throw new IllegalArgumentException(
            String.format("Unsupported collectionNotUnnestedToJson %s", _collectionNotUnnestedToJson));
    }
  }

  private String concat(String left, String right) {
    return left + _delimiter + right;
  }
}
